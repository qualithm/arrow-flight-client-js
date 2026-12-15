import type * as http2 from "node:http2"

import { Http2SessionManager, type Http2SessionOptions } from "@connectrpc/connect-node"

/**
 * An HTTP/2 session manager that raises each session's connection receive
 * window, which HTTP/2 otherwise holds at 64 KiB for every stream on the
 * session together.
 */
export class WindowedSessionManager extends Http2SessionManager {
  readonly #connectionWindowBytes: number
  readonly #raised = new WeakSet<http2.Http2Session>()

  constructor(
    url: string,
    pingOptions: Http2SessionOptions,
    sessionOptions: http2.ClientSessionOptions | http2.SecureClientSessionOptions,
    connectionWindowBytes: number
  ) {
    super(url, pingOptions, sessionOptions)
    this.#connectionWindowBytes = connectionWindowBytes
  }

  override async request(
    method: string,
    path: string,
    headers: http2.OutgoingHttpHeaders,
    options: Omit<http2.ClientSessionRequestOptions, "signal">
  ): Promise<http2.ClientHttp2Stream> {
    const stream = await super.request(method, path, headers, options)
    const { session } = stream
    if (session !== undefined && !this.#raised.has(session)) {
      this.#raised.add(session)
      session.setLocalWindowSize(this.#connectionWindowBytes)
    }
    return stream
  }
}
