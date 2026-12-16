import type * as http2 from "node:http2"

import { Code, ConnectError } from "@connectrpc/connect"
import { Http2SessionManager, type Http2SessionOptions } from "@connectrpc/connect-node"

/** What the manager knows about one HTTP/2 session. */
type SessionState = {
  /** Streams open on the session. */
  open: number
  /** The most streams the server allows at once; undefined until its settings arrive. */
  limit: number | undefined
}

/**
 * Makes `stream.close` with an error code reset a stream whose request body is
 * unfinished, and nothing more.
 *
 * Node.js and Bun end the writable side before they send the reset, so a server
 * that reads to the end of the body takes a failed upload for a complete one
 * and can commit part of it. Aborting the stream sends only the reset.
 */
function resetWithoutEnding(stream: http2.ClientHttp2Stream, abort: AbortController): void {
  const close = stream.close.bind(stream)
  stream.close = (code?: number, callback?: () => void): void => {
    if (code === undefined || code === 0 || stream.writableEnded || stream.destroyed) {
      close(code, callback)
      return
    }
    if (callback !== undefined) {
      stream.once("close", callback)
    }
    abort.abort()
  }
}

/**
 * An HTTP/2 session manager that
 * - raises each session's connection receive window, which HTTP/2 otherwise
 *   holds at 64 KiB for every stream on the session together
 * - never opens more streams than the server allows at once: a request over the
 *   limit waits, in order, for a stream to close
 * - resets a stream whose request body is unfinished without first ending it
 * - can be closed for good
 */
export class ClientSessionManager extends Http2SessionManager {
  readonly #connectionWindowBytes: number
  readonly #sessions = new WeakMap<http2.Http2Session, SessionState>()
  /** The session new requests go to, once one has opened. */
  #current: SessionState | undefined
  /** Requests admitted whose stream has not opened yet. */
  #opening = 0
  readonly #waiting: (() => void)[] = []
  #closed = false

  constructor(
    url: string,
    pingOptions: Http2SessionOptions,
    sessionOptions: http2.ClientSessionOptions | http2.SecureClientSessionOptions,
    connectionWindowBytes: number
  ) {
    super(url, pingOptions, sessionOptions)
    this.#connectionWindowBytes = connectionWindowBytes
  }

  /**
   * Closes the connection with every stream on it, and refuses later requests.
   * `abort` alone lets the next request open a new connection.
   */
  close(): void {
    this.#closed = true
    this.abort()
    this.#admitAll()
  }

  override async request(
    method: string,
    path: string,
    headers: http2.OutgoingHttpHeaders,
    options: Omit<http2.ClientSessionRequestOptions, "signal">
  ): Promise<http2.ClientHttp2Stream> {
    this.#assertOpen()
    await this.#admission()
    let stream: http2.ClientHttp2Stream
    const abort = new AbortController()
    try {
      this.#assertOpen()
      const withSignal: http2.ClientSessionRequestOptions = { ...options, signal: abort.signal }
      stream = await super.request(method, path, headers, withSignal)
      this.#assertOpen()
    } catch (error) {
      this.#opening--
      if (this.#current === undefined) {
        // With no connection there is nothing to wait for: the rest try, and fail, together
        this.#admitAll()
      } else {
        this.#admitWaiting()
      }
      throw error
    }
    this.#opening--
    resetWithoutEnding(stream, abort)
    const { session } = stream
    if (session === undefined) {
      // Destroyed already, so it holds no slot
      this.#admitWaiting()
    } else {
      this.#track(session, stream)
    }
    return stream
  }

  #assertOpen(): void {
    if (this.#closed) {
      // A request under way when close() was called may have opened a connection since
      this.abort()
      throw new ConnectError("client is closed", Code.Canceled)
    }
  }

  /** Waits until the request may open its stream, and counts it as opening. */
  async #admission(): Promise<void> {
    if (this.#current === undefined) {
      // Shares one attempt between calls that start together. If it fails, the
      // request below reports why
      await this.connect()
    }
    if (this.#waiting.length === 0 && this.#hasRoom()) {
      this.#opening++
      return
    }
    await new Promise<void>((resolve) => {
      this.#waiting.push(resolve)
    })
  }

  /**
   * Whether one more stream may open. Until the server's settings say how many
   * may, only one is: a burst sent before then would be refused over the limit.
   */
  #hasRoom(): boolean {
    const { open = 0, limit = 1 } = this.#current ?? {}
    return open + this.#opening < limit
  }

  #admitWaiting(): void {
    while (this.#waiting.length > 0 && this.#hasRoom()) {
      this.#opening++
      this.#waiting.shift()?.()
    }
  }

  #admitAll(): void {
    for (const admit of this.#waiting.splice(0)) {
      this.#opening++
      admit()
    }
  }

  /** Counts a stream against its session until it closes. */
  #track(session: http2.Http2Session, stream: http2.ClientHttp2Stream): void {
    const state = this.#sessions.get(session) ?? this.#adopt(session)
    state.open++
    // The server's settings precede anything else it sends, so any answer means they are in
    const settle = (): void => {
      // Null on Bun 1.3 when the connection closes before they arrive; the limit stays unknown
      const settings = session.remoteSettings as http2.Settings | null
      if (settings !== null) {
        state.limit ??= settings.maxConcurrentStreams ?? Number.POSITIVE_INFINITY
      }
      this.#admitWaiting()
    }
    stream.once("response", settle)
    stream.once("close", () => {
      state.open--
      settle()
    })
  }

  /** Sets up a session on its first stream. */
  #adopt(session: http2.Http2Session): SessionState {
    const state: SessionState = { open: 0, limit: undefined }
    this.#sessions.set(session, state)
    this.#current = state
    ;(session as http2.ClientHttp2Session).setLocalWindowSize(this.#connectionWindowBytes)

    session.on("remoteSettings", ({ maxConcurrentStreams }) => {
      state.limit = maxConcurrentStreams ?? Number.POSITIVE_INFINITY
      this.#admitWaiting()
    })
    // The next request opens another session, whatever is still open on this one
    const retire = (): void => {
      if (this.#current === state) {
        this.#current = undefined
        this.#admitWaiting()
      }
    }
    session.once("goaway", retire)
    session.once("close", retire)
    return state
  }
}
