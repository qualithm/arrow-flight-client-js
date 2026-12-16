import type * as http2 from "node:http2"

import { Code, ConnectError } from "@connectrpc/connect"
import { Http2SessionManager, type Http2SessionOptions } from "@connectrpc/connect-node"

/**
 * An HTTP/2 session manager that raises each session's connection receive
 * window, which HTTP/2 otherwise holds at 64 KiB for every stream on the
 * session together, and that can be closed for good.
 */
export class WindowedSessionManager extends Http2SessionManager {
  readonly #connectionWindowBytes: number
  readonly #raised = new WeakSet<http2.Http2Session>()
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
  }

  override async request(
    method: string,
    path: string,
    headers: http2.OutgoingHttpHeaders,
    options: Omit<http2.ClientSessionRequestOptions, "signal">
  ): Promise<http2.ClientHttp2Stream> {
    this.#assertOpen()
    const stream = await super.request(method, path, headers, options)
    if (this.#closed) {
      // A request caught between connections can reconnect after close()
      this.abort()
      this.#assertOpen()
    }
    const { session } = stream
    if (session !== undefined && !this.#raised.has(session)) {
      this.#raised.add(session)
      session.setLocalWindowSize(this.#connectionWindowBytes)
    }
    return stream
  }

  #assertOpen(): void {
    if (this.#closed) {
      throw new ConnectError("client is closed", Code.Canceled)
    }
  }
}
