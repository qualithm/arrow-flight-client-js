import type * as http2 from "node:http2"

import { create, fromBinary, toBinary } from "@bufbuild/protobuf"
import { timestampDate } from "@bufbuild/protobuf/wkt"
import { type Client, Code, ConnectError, createClient } from "@connectrpc/connect"
import { createGrpcTransport } from "@connectrpc/connect-node"

import {
  type ActionType,
  BasicAuthSchema,
  type FlightData,
  type FlightEndpoint,
  FlightEndpointSchema,
  type FlightInfo,
  FlightService,
  type HandshakeResponse,
  type PollInfo,
  type PutResult,
  RenewFlightEndpointRequestSchema,
  type Result,
  type SchemaResult
} from "../gen/arrow/flight/Flight_pb.js"
import { toFlightDescriptor } from "./descriptor.js"
import {
  FlightAuthError,
  FlightCancelledError,
  FlightConnectionError,
  FlightError,
  FlightMessageSizeError,
  FlightPermissionError,
  FlightServerError,
  FlightStatusCode,
  type FlightStatusDetail,
  FlightTimeoutError
} from "./errors.js"
import { endpointUrls } from "./locations.js"
import { ClientSessionManager } from "./session-manager.js"
import {
  type AuthOptions,
  type AuthProvider,
  type CallOptions,
  type FlightAction,
  type FlightClientOptions,
  type FlightCriteria,
  type FlightDescriptorInput,
  type FlightTicket,
  MAX_MESSAGE_BYTES,
  type ResolvedFlightClientOptions,
  resolveOptions
} from "./types.js"

/** Matches connect's local read, decompressed read or write limit error, capturing the limit. */
const MESSAGE_LIMIT_PATTERN =
  /larger than configured (readMaxBytes|writeMaxBytes) \d+( after decompression)?$/

/** The action that extends an endpoint's expiration time. */
const RENEW_ACTION = "RenewFlightEndpoint"

/** How long before an endpoint expires to renew it, so its fetch doesn't start too late. */
const RENEW_MARGIN_MS = 5_000

/**
 * Checks a message size limit is one the transport can apply.
 *
 * @throws {FlightError} If the value is not an integer from 1 to `MAX_MESSAGE_BYTES`
 */
function assertMessageLimit(name: string, value: number | undefined): void {
  if (
    value !== undefined &&
    !(Number.isInteger(value) && value >= 1 && value <= MAX_MESSAGE_BYTES)
  ) {
    throw new FlightError(`${name} must be an integer from 1 to ${String(MAX_MESSAGE_BYTES)}`)
  }
}

/** The HTTP/2 default receive window, and the largest window the protocol allows. */
const MIN_WINDOW_BYTES = 65_535
const MAX_WINDOW_BYTES = 2 ** 31 - 1

/**
 * Checks a receive window size is one HTTP/2 allows and not below its default.
 *
 * @throws {FlightError} If the value is not an integer from 65535 to 2147483647
 */
function assertWindowSize(name: string, value: number): void {
  if (!(Number.isInteger(value) && value >= MIN_WINDOW_BYTES && value <= MAX_WINDOW_BYTES)) {
    throw new FlightError(
      `${name} must be an integer from ${String(MIN_WINDOW_BYTES)} to ${String(MAX_WINDOW_BYTES)}`
    )
  }
}

/** The gRPC name of each ConnectRPC code, which spells one of them differently. */
const STATUS_CODES: Record<Code, FlightStatusCode> = {
  [Code.Canceled]: FlightStatusCode.Cancelled,
  [Code.Unknown]: FlightStatusCode.Unknown,
  [Code.InvalidArgument]: FlightStatusCode.InvalidArgument,
  [Code.DeadlineExceeded]: FlightStatusCode.DeadlineExceeded,
  [Code.NotFound]: FlightStatusCode.NotFound,
  [Code.AlreadyExists]: FlightStatusCode.AlreadyExists,
  [Code.PermissionDenied]: FlightStatusCode.PermissionDenied,
  [Code.ResourceExhausted]: FlightStatusCode.ResourceExhausted,
  [Code.FailedPrecondition]: FlightStatusCode.FailedPrecondition,
  [Code.Aborted]: FlightStatusCode.Aborted,
  [Code.OutOfRange]: FlightStatusCode.OutOfRange,
  [Code.Unimplemented]: FlightStatusCode.Unimplemented,
  [Code.Internal]: FlightStatusCode.Internal,
  [Code.Unavailable]: FlightStatusCode.Unavailable,
  [Code.DataLoss]: FlightStatusCode.DataLoss,
  [Code.Unauthenticated]: FlightStatusCode.Unauthenticated
}

/** The details a server attached to an error, without any set locally to be sent. */
function statusDetails({ details }: ConnectError): FlightStatusDetail[] {
  return details.flatMap((detail) =>
    "type" in detail ? [{ type: detail.type, value: detail.value }] : []
  )
}

/** Node error codes that mean the connection itself was lost or refused. */
const CONNECTION_LOSS_CODES = new Set(["ECONNRESET", "ECONNREFUSED", "EPIPE"])

/** The errors in a cause chain, outermost first. */
function causeChain(error: unknown): (Error & { code?: unknown })[] {
  const chain: Error[] = []
  let current = error
  while (current instanceof Error && !chain.includes(current)) {
    chain.push(current)
    current = current.cause
  }
  return chain
}

/** Whether an aborted call's cause chain shows a reset or refused socket rather than a server-chosen abort. */
function isConnectionLoss(error: unknown): boolean {
  return causeChain(error).some(
    ({ code }) => typeof code === "string" && CONNECTION_LOSS_CODES.has(code)
  )
}

/**
 * Whether the server refused a call's stream. HTTP/2 guarantees it did no work
 * on one (RFC 9113, section 8.7), so the call is safe to send again.
 */
function isRefusedStream(error: unknown): boolean {
  return causeChain(error).some(({ message }) =>
    /error code (NGHTTP2_)?REFUSED_STREAM/.test(message)
  )
}

/**
 * Whether the client itself dropped the connection under the call, as it does
 * when a keepalive ping times out. Bun 1.3 loses the reason the connection was
 * dropped for and fails the call with this internal error instead.
 */
function isDroppedConnection({ code, cause }: ConnectError): boolean {
  return (
    code === Code.Internal &&
    causeChain(cause).some(({ message }) => message.includes("error code NGHTTP2_CANCEL"))
  )
}

/**
 * Whether the server closed the connection under the call with an error, as
 * GOAWAY does when it finds a client abusive. The call got no answer, so this
 * is a lost connection, though Connect reports it as an internal error. Bun 1.3
 * fails the call's stream with the GOAWAY's code instead of the session.
 */
function isClosedSession({ code, cause }: ConnectError): boolean {
  return (
    code === Code.Internal &&
    causeChain(cause).some(
      (error) =>
        error.code === "ERR_HTTP2_SESSION_ERROR" ||
        error.message.includes("error code NGHTTP2_ENHANCE_YOUR_CALM")
    )
  )
}

/** Runs a unary call, sending it once more if the server refuses its stream. */
async function resendRefused<T>(call: () => Promise<T>): Promise<T> {
  try {
    return await call()
  } catch (error) {
    if (!isRefusedStream(error)) {
      throw error
    }
    return call()
  }
}

/** Runs a server-streaming call, sending it once more if the server refuses its stream. */
async function* resendRefusedStream<T>(start: () => AsyncIterable<T>): AsyncGenerator<T> {
  let yielded = false
  try {
    for await (const item of start()) {
      yielded = true
      yield item
    }
    return
  } catch (error) {
    if (yielded || !isRefusedStream(error)) {
      throw error
    }
  }
  yield* start()
}

/**
 * Passes on `source`'s items, noting the error if reading it fails. Connect
 * reports such a failure as an internal error of the call.
 */
function trackFailure<T>(source: AsyncIterable<T>): {
  items: AsyncIterable<T>
  failure: () => { error: unknown } | undefined
} {
  let failure: { error: unknown } | undefined
  async function* items(): AsyncGenerator<T> {
    const iterator = source[Symbol.asyncIterator]()
    let open = true
    try {
      for (;;) {
        let result: IteratorResult<T>
        try {
          result = await iterator.next()
        } catch (error) {
          open = false
          failure = { error }
          throw error
        }
        if (result.done === true) {
          open = false
          return
        }
        yield result.value
      }
    } finally {
      if (open) {
        await iterator.return?.()
      }
    }
  }
  return { items: items(), failure: () => failure }
}

/** The token bearer credentials carry, if they are bearer credentials with one. */
function bearerToken(auth: AuthOptions | undefined): string | undefined {
  return auth?.type === "bearer" && auth.token !== "" ? auth.token : undefined
}

/**
 * One set of headers over another. Header names are case-insensitive, and a second key of another
 * case would be joined into one value, so a replaced header leaves no other.
 */
function replaceHeaders(
  headers: Record<string, string>,
  over: Record<string, string>
): Record<string, string> {
  const names = new Set(Object.keys(over).map((name) => name.toLowerCase()))
  const kept = Object.entries(headers).filter(([name]) => !names.has(name.toLowerCase()))
  return { ...Object.fromEntries(kept), ...over }
}

/** The authorization header value for a bearer token. */
function bearerHeader(token: string | undefined): string | undefined {
  return token === undefined ? undefined : `Bearer ${token}`
}

/**
 * Headers a request can carry. Checked first, since Node's own error for a value it refuses quotes
 * the value, token and all.
 *
 * @throws {FlightError} naming the header, not its value
 */
function sendable(headers: Record<string, string>): Record<string, string> {
  for (const [name, value] of Object.entries<unknown>(headers)) {
    // `Headers` drops these around a value, and no other space, so a line break before one stays.
    const sent = String(value).replace(/^[\t\n\r ]+|[\t\n\r ]+$/g, "")
    if (/[\0\r\n\u0100-\uffff]/.test(sent)) {
      throw new FlightError(`${name} header malformed: copy its value again`)
    }
  }
  return headers
}

/** The bearer token a server sent in its response headers, if it sent one. */
function responseToken(headers: Headers): string | undefined {
  return /^Bearer +(\S+)$/i.exec(headers.get("authorization") ?? "")?.[1]
}

/** A rejection from `authProvider`, kept apart so each caller can name its own operation. */
class CredentialProviderFailure extends Error {
  constructor(cause: unknown) {
    super("credential provider failed", { cause })
  }
}

/**
 * Low-level Arrow Flight client for communicating with Flight servers.
 *
 * This client provides access to all core Flight RPC methods.
 * For SQL operations, use `FlightSqlClient` instead.
 *
 * @example
 * ```ts
 * const client = new FlightClient({ url: "https://flight.example.com:8815" })
 *
 * const info = await client.getFlightInfo({ type: "cmd", cmd: myCommand })
 * for await (const flight of client.listFlights()) {
 *   console.log(flight)
 * }
 *
 * client.close()
 * ```
 */
export class FlightClient implements AsyncDisposable {
  readonly #options: ResolvedFlightClientOptions
  readonly #client: Client<typeof FlightService>
  readonly #sessionManager: ClientSessionManager
  /** Aborted by `close()`; every call's signal derives from it. */
  readonly #lifetime = new AbortController()
  /** Whether the server renews endpoints, once asked. */
  #renews: boolean | undefined
  #authenticated = false
  #authToken: string | undefined
  /** Resolves credentials: `authProvider`, or static basic auth, which needs a handshake too. */
  readonly #authProvider: AuthProvider | undefined
  /** Credentials most recently resolved from `#authProvider`, if there is one. */
  #currentAuth: AuthOptions | undefined
  /** Counts the times credentials came into force, to tell which ones a call was sent with. */
  #authGeneration = 0
  /** Coalesces concurrent refreshes so a burst of rejections triggers one handshake. */
  #refreshInFlight: Promise<string | undefined> | undefined
  /** A client for each other server an endpoint was fetched from, by URL. */
  readonly #locations = new Map<string, FlightClient>()

  /**
   * @param options - Client configuration
   * @throws {FlightError} If `tls` is set and `url` is not an `https://` URL,
   * `readMaxBytes` or `writeMaxBytes` is not an integer from 1 to 4294967295, or
   * `connectionWindowBytes` or `streamWindowBytes` is not an integer from 65535 to 2147483647
   */
  constructor(options: FlightClientOptions) {
    this.#options = resolveOptions(options)
    const { auth, authProvider } = this.#options
    this.#authProvider = authProvider ?? (auth?.type === "basic" ? () => auth : undefined)

    // Over a cleartext URL the TLS options would be ignored and credentials sent in plaintext
    if (this.#options.tls !== undefined && !/^https:\/\//i.test(this.#options.url)) {
      throw new FlightError("tls options require an https:// url")
    }
    assertMessageLimit("readMaxBytes", this.#options.readMaxBytes)
    assertMessageLimit("writeMaxBytes", this.#options.writeMaxBytes)

    assertWindowSize("connectionWindowBytes", this.#options.connectionWindowBytes)
    assertWindowSize("streamWindowBytes", this.#options.streamWindowBytes)

    this.#sessionManager = new ClientSessionManager(
      this.#options.url,
      {
        pingIntervalMs: this.#options.pingIntervalMs,
        pingTimeoutMs: this.#options.pingTimeoutMs,
        idleConnectionTimeoutMs: this.#options.idleConnectionTimeoutMs
      },
      this.#buildNodeOptions(),
      this.#options.connectionWindowBytes
    )

    const transport = createGrpcTransport({
      baseUrl: this.#options.url,
      sessionManager: this.#sessionManager,
      readMaxBytes: this.#options.readMaxBytes,
      writeMaxBytes: this.#options.writeMaxBytes,
      sendCompression: this.#options.sendCompression,
      acceptCompression: this.#options.acceptCompression
    })

    this.#client = createClient(FlightService, transport)
  }

  /**
   * The base URL of the Flight server.
   */
  get url(): string {
    return this.#options.url
  }

  /**
   * Whether the client has been closed.
   */
  get closed(): boolean {
    return this.#lifetime.signal.aborted
  }

  /**
   * Whether the client has been authenticated via handshake.
   */
  get authenticated(): boolean {
    return this.#authenticated
  }

  /**
   * Close the client for good: cancel every call in flight and close the
   * connection.
   *
   * A pending call, and a stream being iterated, rejects at once with a
   * `FlightCancelledError`, as does any call made afterwards. An upload still
   * in flight may or may not have been applied by the server. This is teardown
   * for the whole client; to cancel one call, pass a `signal` in its
   * `CallOptions`.
   */
  close(): void {
    if (this.closed) {
      return
    }
    this.#lifetime.abort(new ConnectError("client is closed", Code.Canceled))
    this.#sessionManager.close()
    for (const client of this.#locations.values()) {
      client.close()
    }
  }

  /** Closes the client when an `await using` scope ends. */
  async [Symbol.asyncDispose](): Promise<void> {
    this.close()
    return Promise.resolve()
  }

  /**
   * Perform Flight Handshake authentication.
   *
   * A client with basic credentials runs this itself before its first call, and
   * again when the server rejects its session as unauthenticated. Call it
   * directly only to send a custom handshake payload.
   *
   * @param payload - Raw handshake payload. By default, basic credentials are
   * sent both as a BasicAuth payload and in an `authorization: Basic` header
   * @param options - Per-call signal and deadline; the deadline defaults to `timeoutMs`
   * @returns The session token: the bearer token in the response's
   * `authorization` header if there is one, else the response payload
   * @throws {FlightTimeoutError} If the deadline passes first
   */
  async handshake(payload?: Uint8Array, options?: CallOptions): Promise<string> {
    this.#assertOpen()
    // A handshake already in flight opens the session this one would: share it. Only
    // one runs at a time, so none can resolve after a newer one and replace its session
    for (let inFlight = this.#refreshInFlight; inFlight !== undefined; ) {
      const shared = await inFlight.catch(() => undefined)
      if (shared !== undefined) {
        return shared
      }
      inFlight = this.#refreshInFlight
    }
    const run: Promise<string> = this.#explicitHandshake(payload, options).finally(() => {
      if (this.#refreshInFlight === run) {
        this.#refreshInFlight = undefined
      }
    })
    this.#refreshInFlight = run
    return run
  }

  /** Runs an explicit handshake and puts its session in force. */
  async #explicitHandshake(payload?: Uint8Array, options?: CallOptions): Promise<string> {
    const token = await this.#requestSessionToken(this.#effectiveAuth(), payload, options)
    this.#authToken = token
    this.#authenticated = true
    if (this.#options.authProvider === undefined) {
      // This session stands in for the one the first call would open
      this.#currentAuth = this.#options.auth
    }
    this.#authGeneration++
    return token
  }

  /**
   * Runs the Handshake RPC and returns the session token, leaving the
   * credentials in force as they are.
   *
   * @param auth - The credentials to present
   * @param payload - Raw handshake payload, else built from basic credentials
   */
  async #requestSessionToken(
    auth: AuthOptions | undefined,
    payload?: Uint8Array,
    options?: CallOptions
  ): Promise<string> {
    const call = this.#callOptions(options, this.#options.timeoutMs)

    let handshakePayload = payload
    let authorization = bearerHeader(bearerToken(auth))
    if (!handshakePayload && auth?.type === "basic") {
      // Servers read the credentials from either place, so send both
      const { username, password } = auth.credentials
      handshakePayload = toBinary(BasicAuthSchema, create(BasicAuthSchema, { username, password }))
      authorization = `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}`
    }

    if (!handshakePayload) {
      throw new FlightError(
        "no handshake payload provided and no basic auth credentials configured"
      )
    }

    try {
      // Create async iterable with single handshake request
      const requests = async function* (): AsyncGenerator<
        { protocolVersion: bigint; payload: Uint8Array },
        void,
        unknown
      > {
        yield await Promise.resolve({
          protocolVersion: 0n,
          payload: handshakePayload
        })
      }

      // The session token is what this handshake replaces, so never present it
      let headerToken: string | undefined
      const stream = this.#client.handshake(requests(), {
        ...call,
        headers: this.#headersWithAuthorization(authorization),
        onHeader: (headers) => {
          headerToken = responseToken(headers)
        }
      })

      let response: HandshakeResponse | undefined
      for await (const msg of stream) {
        response = msg
        break // Only need first response
      }

      // A server that puts the token in the header may send a placeholder payload, or no message
      if (headerToken !== undefined) {
        return headerToken
      }
      if (!response) {
        throw new FlightAuthError("handshake failed: no response from server")
      }
      return new TextDecoder().decode(response.payload)
    } catch (error) {
      if (FlightError.isError(error)) {
        throw error
      }
      throw this.#wrapError(error, "handshake", call.timeoutMs)
    }
  }

  /**
   * Authenticate with the server using configured credentials.
   *
   * Calls authenticate themselves, so this is only needed to check credentials
   * early or to replace a session before it expires. For basic auth, it calls
   * the Handshake RPC. For bearer auth, no action is needed (token is sent in
   * headers).
   *
   * When an `authProvider` is configured, this re-resolves credentials through
   * it, so callers who know a credential has rotated can adopt it eagerly
   * rather than waiting for the server to reject a call.
   *
   * @returns The authentication token (if applicable)
   * @throws {FlightAuthError} If `authProvider` fails, with its error as `cause`
   */
  async authenticate(): Promise<string | undefined> {
    this.#assertOpen()

    if (this.#authProvider !== undefined) {
      return this.#refreshAuth("authenticate")
    }

    if (this.#options.auth?.type === "bearer") {
      this.#authenticated = true
      return this.#options.auth.token
    }

    // No auth configured
    return undefined
  }

  /**
   * Get information about a specific flight.
   *
   * @param descriptor - Flight descriptor identifying the dataset
   * @param options - Per-call signal and deadline; the deadline defaults to `timeoutMs`
   * @returns Flight information including schema and endpoints
   * @throws {FlightTimeoutError} If the deadline passes first
   */
  async getFlightInfo(
    descriptor: FlightDescriptorInput,
    options?: CallOptions
  ): Promise<FlightInfo> {
    this.#assertOpen()
    const call = this.#callOptions(options, this.#options.timeoutMs)
    return this.#withReauth(
      "getFlightInfo",
      async () =>
        this.#client.getFlightInfo(toFlightDescriptor(descriptor), {
          ...call,
          ...this.#requestAuth()
        }),
      call.timeoutMs
    )
  }

  /**
   * Poll for updated flight information (useful for long-running queries).
   *
   * @param descriptor - Flight descriptor identifying the dataset
   * @param options - Per-call signal and deadline; the deadline defaults to `timeoutMs`
   * @returns Poll information with progress and updated flight info
   * @throws {FlightTimeoutError} If the deadline passes first
   */
  async pollFlightInfo(
    descriptor: FlightDescriptorInput,
    options?: CallOptions
  ): Promise<PollInfo> {
    this.#assertOpen()
    const call = this.#callOptions(options, this.#options.timeoutMs)
    return this.#withReauth(
      "pollFlightInfo",
      async () =>
        this.#client.pollFlightInfo(toFlightDescriptor(descriptor), {
          ...call,
          ...this.#requestAuth()
        }),
      call.timeoutMs
    )
  }

  /**
   * Get the schema for a flight.
   *
   * @param descriptor - Flight descriptor identifying the dataset
   * @param options - Per-call signal and deadline; the deadline defaults to `timeoutMs`
   * @returns Schema result containing the Arrow schema bytes
   * @throws {FlightTimeoutError} If the deadline passes first
   */
  async getSchema(descriptor: FlightDescriptorInput, options?: CallOptions): Promise<SchemaResult> {
    this.#assertOpen()
    const call = this.#callOptions(options, this.#options.timeoutMs)
    return this.#withReauth(
      "getSchema",
      async () =>
        this.#client.getSchema(toFlightDescriptor(descriptor), {
          ...call,
          ...this.#requestAuth()
        }),
      call.timeoutMs
    )
  }

  /**
   * List available flights matching the given criteria.
   *
   * @param criteria - Optional filter criteria for listing flights
   * @param options - Per-call signal and deadline; no deadline by default
   * @yields FlightInfo for each matching flight
   */
  async *listFlights(criteria?: FlightCriteria, options?: CallOptions): AsyncIterable<FlightInfo> {
    this.#assertOpen()
    const call = this.#callOptions(options)
    yield* this.#streamWithReauth(
      "listFlights",
      () =>
        this.#client.listFlights(
          { expression: criteria?.expression ?? new Uint8Array() },
          { ...call, ...this.#requestAuth() }
        ),
      call.timeoutMs
    )
  }

  /**
   * List available actions supported by the server.
   *
   * @param options - Per-call signal and deadline; no deadline by default
   * @yields ActionType describing each available action
   */
  async *listActions(options?: CallOptions): AsyncIterable<ActionType> {
    this.#assertOpen()
    const call = this.#callOptions(options)
    yield* this.#streamWithReauth(
      "listActions",
      () => this.#client.listActions({}, { ...call, ...this.#requestAuth() }),
      call.timeoutMs
    )
  }

  /**
   * Execute a custom action on the server.
   *
   * @param action - The action to execute (type and optional body)
   * @param options - Per-call signal and deadline; no deadline by default
   * @yields Result messages from the server
   */
  async *doAction(action: FlightAction, options?: CallOptions): AsyncIterable<Result> {
    this.#assertOpen()
    const call = this.#callOptions(options)
    yield* this.#streamWithReauth(
      "doAction",
      () =>
        this.#client.doAction(
          { type: action.type, body: action.body ?? new Uint8Array() },
          { ...call, ...this.#requestAuth() }
        ),
      call.timeoutMs
    )
  }

  /**
   * Retrieve flight data for the given ticket.
   * Returns an async iterable of FlightData messages.
   *
   * Use the IPC decoding utilities to convert FlightData to Arrow RecordBatches:
   * - `decodeFlightDataStream()` - decode to RecordBatch stream
   * - `decodeFlightDataToTable()` - decode to a single Table
   *
   * @param ticket - The ticket identifying the data to retrieve
   * @param options - Per-call signal and deadline; no deadline by default
   * @yields FlightData messages containing Arrow IPC data
   *
   * @example
   * ```ts
   * import { decodeFlightDataStream } from "@qualithm/arrow-flight-client"
   *
   * const stream = client.doGet(ticket)
   * for await (const batch of decodeFlightDataStream(stream)) {
   *   console.log(`Received batch with ${batch.numRows} rows`)
   * }
   * ```
   */
  async *doGet(ticket: FlightTicket, options?: CallOptions): AsyncIterable<FlightData> {
    this.#assertOpen()
    const call = this.#callOptions(options)
    yield* this.#streamWithReauth(
      "doGet",
      () => this.#client.doGet(ticket, { ...call, ...this.#requestAuth() }),
      call.timeoutMs
    )
  }

  /**
   * Retrieve the data of one endpoint of a `FlightInfo`, from the server that
   * holds it.
   *
   * An endpoint that names no location, or asks to reuse the connection, is
   * fetched from this client's server. For any other, the client opens a
   * connection to the named server, with this client's authentication, headers
   * and TLS options, and keeps it for later endpoints until `close()`. Where an
   * endpoint names several locations, the next is tried when one fails before
   * it has sent any data.
   *
   * An endpoint past its `expirationTime`, or within a few seconds of it, is
   * first renewed with the `RenewFlightEndpoint` action where this client's
   * server lists it.
   *
   * @param endpoint - An endpoint from `FlightInfo.endpoint`. One with no
   * ticket yields nothing
   * @param options - Per-call signal and deadline; no deadline by default
   * @yields FlightData messages
   * @throws {FlightError} If none of the locations is one the client supports:
   * `grpc`, `grpc+tcp` or `grpc+tls`, and only `grpc+tls` when this client's own
   * connection is encrypted. Also if the endpoint has expired and the server
   * doesn't renew it
   *
   * @example
   * ```ts
   * const info = await client.getFlightInfo(descriptor)
   * for (const endpoint of info.endpoint) {
   *   for await (const batch of decodeFlightDataStream(client.fetchEndpoint(endpoint))) {
   *     console.log(batch.numRows)
   *   }
   * }
   * ```
   */
  async *fetchEndpoint(endpoint: FlightEndpoint, options?: CallOptions): AsyncIterable<FlightData> {
    this.#assertOpen()
    // Checked before renewal too, so an unsupported location rejects without a call
    endpointUrls(endpoint, this.url)
    if (endpoint.ticket === undefined) {
      return
    }
    const current = await this.#renewExpiring(endpoint, options)
    const urls = endpointUrls(current, this.url)
    const { ticket } = current
    if (ticket === undefined) {
      return
    }
    for (const [index, url] of urls.entries()) {
      let started = false
      try {
        for await (const data of this.#clientAt(url).doGet(ticket, options)) {
          started = true
          yield data
        }
        return
      } catch (error) {
        const stopped = FlightCancelledError.isError(error) || FlightTimeoutError.isError(error)
        if (started || stopped || index === urls.length - 1) {
          throw error
        }
      }
    }
  }

  /**
   * Renews an endpoint that has expired or is about to.
   *
   * @returns The renewed endpoint, or the one given when it has time left
   * @throws {FlightError} If it has expired and the server doesn't renew it
   */
  async #renewExpiring(
    endpoint: FlightEndpoint,
    options: CallOptions | undefined
  ): Promise<FlightEndpoint> {
    if (endpoint.expirationTime === undefined) {
      return endpoint
    }
    const expires = timestampDate(endpoint.expirationTime)
    if (expires.getTime() - Date.now() > RENEW_MARGIN_MS) {
      return endpoint
    }
    // Both calls are short, so they take a unary call's default deadline
    const call = { ...options, timeoutMs: options?.timeoutMs ?? this.#options.timeoutMs }
    let cause: unknown
    try {
      if (await this.#offersRenewal(call)) {
        const request = create(RenewFlightEndpointRequestSchema, { endpoint })
        const body = toBinary(RenewFlightEndpointRequestSchema, request)
        for await (const result of this.doAction({ type: RENEW_ACTION, body }, call)) {
          return fromBinary(FlightEndpointSchema, result.body)
        }
      }
    } catch (error) {
      if (FlightCancelledError.isError(error) || FlightTimeoutError.isError(error)) {
        throw error
      }
      cause = error
    }
    if (expires.getTime() > Date.now()) {
      return endpoint
    }
    throw new FlightError(
      `endpoint expired at ${expires.toISOString()} and the server did not renew it`,
      cause
    )
  }

  /** Whether the server lists the renewal action. Asked once, when an endpoint first needs it. */
  async #offersRenewal(call: CallOptions): Promise<boolean> {
    if (this.#renews === undefined) {
      let renews = false
      for await (const { type } of this.listActions(call)) {
        renews ||= type === RENEW_ACTION
      }
      this.#renews = renews
    }
    return this.#renews
  }

  /** The client for a server: this one for its own URL, else one that shares its options. */
  #clientAt(url: string): FlightClient {
    const { origin } = new URL(url)
    if (origin === new URL(this.url).origin) {
      return this
    }
    const existing = this.#locations.get(origin)
    if (existing !== undefined) {
      return existing
    }
    this.#assertOpen()
    const client = new FlightClient({ ...this.#options, url })
    this.#locations.set(origin, client)
    return client
  }

  /**
   * Upload data to the server.
   * Returns an async iterable of PutResult messages containing server acknowledgements.
   *
   * Use the IPC encoding utilities to create FlightData from Arrow data:
   * - `encodeRecordBatchesToFlightData()` - encode RecordBatch stream
   * - `encodeTableToFlightData()` - encode a Table
   *
   * If `data` throws, the upload is reset without being ended, so the server
   * cannot take it for a complete one, and the call rejects with the error
   * `data` threw.
   *
   * @param data - Async iterable of FlightData messages to upload, the first carrying the descriptor
   * (see `withDescriptor`)
   * @param options - Per-call signal and deadline; no deadline by default
   * @yields PutResult messages from the server
   * @throws {FlightAuthError} If the server rejects the credentials. The upload
   * is not replayed, but basic credentials and an `authProvider`'s have been
   * refreshed by then, so the caller can upload again at once.
   * @throws {FlightServerError} If the server refuses the upload.
   * @throws The error `data` threw, unwrapped, if reading `data` fails. The
   * server may already hold the messages sent before it.
   *
   * @example
   * ```ts
   * import { encodeTableToFlightData, withDescriptor } from "@qualithm/arrow-flight-client"
   *
   * const upload = withDescriptor(encodeTableToFlightData(table), {
   *   type: "path",
   *   path: ["my", "table"]
   * })
   * for await (const result of client.doPut(upload)) {
   *   console.log("Server acknowledged:", result.appMetadata)
   * }
   * ```
   */
  async *doPut(data: AsyncIterable<FlightData>, options?: CallOptions): AsyncIterable<PutResult> {
    this.#assertOpen()
    const call = this.#callOptions(options)
    await this.#ensureAuth("doPut")
    const generation = this.#authGeneration
    const input = trackFailure(data)
    try {
      const stream = this.#client.doPut(input.items, {
        ...call,
        ...this.#requestAuth()
      })
      for await (const result of stream) {
        yield result
      }
    } catch (error) {
      const failure = input.failure()
      if (failure !== undefined) {
        throw failure.error
      }
      const wrapped = this.#wrapError(error, "doPut", call.timeoutMs)
      // Refreshed for the caller's next upload, but not replayed: the stream has
      // already been partly drained by the time a rejection arrives
      if (this.#canReauth(wrapped)) {
        await this.#refreshRejectedAuth("doPut", generation)
      }
      throw wrapped
    }
  }

  // ── Private helpers ──────────────────────────────────────────────────

  /**
   * The signal and deadline to pass to connect for one call. The signal aborts
   * with the caller's or with the client. The deadline is the caller's
   * `timeoutMs` if given, else `defaultTimeoutMs`. `0` means no deadline,
   * since connect treats a deadline of 0 as already expired.
   */
  #callOptions(
    options: CallOptions | undefined,
    defaultTimeoutMs?: number
  ): { signal: AbortSignal; timeoutMs?: number } {
    const timeoutMs = options?.timeoutMs ?? defaultTimeoutMs
    return {
      signal: AbortSignal.any([
        this.#lifetime.signal,
        ...(options?.signal === undefined ? [] : [options.signal])
      ]),
      timeoutMs: timeoutMs !== undefined && timeoutMs > 0 ? timeoutMs : undefined
    }
  }

  /** Throws if the client has been closed. */
  #assertOpen(): void {
    if (this.closed) {
      throw new FlightCancelledError("client is closed")
    }
  }

  /** Builds Node.js HTTP/2 options: the per-stream receive window and TLS configuration. */
  #buildNodeOptions(): http2.ClientSessionOptions | http2.SecureClientSessionOptions {
    const nodeOptions: Record<string, unknown> = {
      ...this.#options.nodeOptions,
      settings: {
        ...this.#options.nodeOptions?.settings,
        initialWindowSize: this.#options.streamWindowBytes
      }
    }

    // Apply TLS options if configured
    if (this.#options.tls) {
      const { tls } = this.#options
      if (tls.cert !== undefined) {
        nodeOptions.cert = tls.cert
      }
      if (tls.key !== undefined) {
        nodeOptions.key = tls.key
      }
      if (tls.ca !== undefined) {
        nodeOptions.ca = tls.ca
      }
      if (tls.passphrase !== undefined && tls.passphrase !== "") {
        nodeOptions.passphrase = tls.passphrase
      }
      if (tls.rejectUnauthorized !== undefined) {
        nodeOptions.rejectUnauthorized = tls.rejectUnauthorized
      }
    }

    return nodeOptions
  }

  /**
   * The headers for one call, with the authorization value resolved for it, and
   * the callback that adopts a token the server rotates to in its response.
   */
  #requestAuth(): { headers: Record<string, string>; onHeader: (headers: Headers) => void } {
    // The handshake session token, else the credentials in force
    const session = this.#authToken === "" ? undefined : this.#authToken
    const token = session ?? bearerToken(this.#effectiveAuth())
    const generation = this.#authGeneration
    return {
      headers: this.#headersWithAuthorization(bearerHeader(token)),
      onHeader: (headers) => {
        const rotated = responseToken(headers)
        // Only in exchange for a token, and never over credentials refreshed since the call
        if (rotated !== undefined && token !== undefined && generation === this.#authGeneration) {
          this.#authToken = rotated
        }
      }
    }
  }

  /** The configured headers and this call's own, with `authorization` in place of any they hold. */
  #headersWithAuthorization(authorization: string | undefined): Record<string, string> {
    const { headers = {}, callHeaders } = this.#options
    const merged = replaceHeaders(headers, callHeaders?.() ?? {})
    return sendable(
      authorization === undefined
        ? merged
        : replaceHeaders(merged, { Authorization: authorization })
    )
  }

  /** The credentials in force: provider-resolved if available, else static config. */
  #effectiveAuth(): AuthOptions | undefined {
    return this.#currentAuth ?? this.#options.auth
  }

  /**
   * Resolves credentials before the first request, so it isn't spent on a
   * rejection. Calls made while they resolve join that resolve and wait for it;
   * after a failed one, the next call resolves again.
   */
  async #ensureAuth(operation: string): Promise<void> {
    if (this.#authProvider === undefined || this.#currentAuth !== undefined) {
      return
    }
    await this.#refreshAuth(operation)
  }

  /**
   * Re-resolves credentials through the provider, coalescing concurrent callers.
   *
   * @throws {FlightAuthError} If the provider fails, naming `operation`, with its error as `cause`
   */
  async #refreshAuth(operation: string): Promise<string | undefined> {
    if (this.#refreshInFlight === undefined) {
      const refresh: Promise<string | undefined> = this.#resolveFromProvider().finally(() => {
        if (this.#refreshInFlight === refresh) {
          this.#refreshInFlight = undefined
        }
      })
      this.#refreshInFlight = refresh
    }
    try {
      return await this.#refreshInFlight
    } catch (error) {
      if (error instanceof CredentialProviderFailure) {
        throw new FlightAuthError(`${operation} failed: ${error.message}`, error.cause)
      }
      throw error
    }
  }

  /**
   * Refreshes the credentials a rejected call was sent with, unless another
   * call's rejection already has.
   */
  async #refreshRejectedAuth(operation: string, generation: number): Promise<void> {
    if (generation === this.#authGeneration) {
      await this.#refreshAuth(operation)
    }
  }

  /** Calls the provider and applies the credentials it returns. */
  async #resolveFromProvider(): Promise<string | undefined> {
    const provider = this.#authProvider
    if (provider === undefined) {
      return undefined
    }

    let auth: AuthOptions
    try {
      auth = await provider()
    } catch (error) {
      throw new CredentialProviderFailure(error)
    }

    // Nothing changes until the handshake succeeds: requests sent during a
    // refresh keep the previous session token, and a first handshake that fails
    // leaves no credentials in force, so the next call resolves them again
    const sessionToken = auth.type === "basic" ? await this.#requestSessionToken(auth) : undefined
    this.#currentAuth = auth
    this.#authToken = sessionToken
    this.#authenticated = auth.type !== "none"
    this.#authGeneration++
    return sessionToken ?? bearerToken(auth)
  }

  /** Whether a failed call is worth retrying with freshly resolved credentials. */
  #canReauth(error: FlightError): boolean {
    return this.#authProvider !== undefined && FlightAuthError.isError(error)
  }

  /** Runs a unary call, retrying once with fresh credentials if the server rejects it. */
  async #withReauth<T>(
    operation: string,
    call: () => Promise<T>,
    timeoutMs: number | undefined
  ): Promise<T> {
    await this.#ensureAuth(operation)
    const generation = this.#authGeneration

    try {
      return await resendRefused(call)
    } catch (error) {
      const wrapped = this.#wrapError(error, operation, timeoutMs)
      if (!this.#canReauth(wrapped)) {
        throw wrapped
      }
      await this.#refreshRejectedAuth(operation, generation)
    }

    try {
      return await resendRefused(call)
    } catch (error) {
      throw this.#wrapError(error, operation, timeoutMs)
    }
  }

  /**
   * Runs a server-streaming call, retrying once with fresh credentials if the
   * server rejects it.
   *
   * Only retries when the rejection arrives before any message, since a
   * consumer that has already seen part of a stream would otherwise see the
   * opening messages twice. A later rejection still refreshes the credentials
   * for the next call.
   */
  async *#streamWithReauth<T>(
    operation: string,
    start: () => AsyncIterable<T>,
    timeoutMs: number | undefined
  ): AsyncIterable<T> {
    await this.#ensureAuth(operation)
    const generation = this.#authGeneration

    let yielded = false
    try {
      for await (const item of resendRefusedStream(start)) {
        yielded = true
        yield item
      }
      return
    } catch (error) {
      const wrapped = this.#wrapError(error, operation, timeoutMs)
      if (!this.#canReauth(wrapped)) {
        throw wrapped
      }
      await this.#refreshRejectedAuth(operation, generation)
      if (yielded) {
        throw wrapped
      }
    }

    try {
      yield* resendRefusedStream(start)
    } catch (error) {
      throw this.#wrapError(error, operation, timeoutMs)
    }
  }

  /**
   * Maps the codes connect-node gives transport failures (refused, reset,
   * unresolvable or timed-out connections, deadlines and cancellation) to the
   * matching FlightError subclass, or returns undefined for a server status.
   */
  #wrapTransportError(
    error: ConnectError,
    operation: string,
    timeoutMs: number | undefined
  ): FlightError | undefined {
    const message = `${operation} failed: ${error.message}`
    const { code } = error
    if (
      code === Code.Unavailable ||
      (code === Code.Aborted && isConnectionLoss(error)) ||
      isRefusedStream(error) ||
      isDroppedConnection(error) ||
      isClosedSession(error)
    ) {
      return new FlightConnectionError(message, this.#options.url, error)
    }
    if (code === Code.DeadlineExceeded) {
      return new FlightTimeoutError(message, timeoutMs ?? 0, error)
    }
    if (code === Code.Canceled) {
      return new FlightCancelledError(message, error)
    }
    return undefined
  }

  /**
   * Wraps errors in appropriate FlightError subclasses based on error type.
   * `timeoutMs` is the deadline the call ran under, if any, for a
   * `FlightTimeoutError`.
   */
  #wrapError(error: unknown, operation: string, timeoutMs?: number): FlightError {
    if (FlightError.isError(error)) {
      return error
    }

    if (error instanceof ConnectError) {
      if (error.code === Code.Unauthenticated) {
        return new FlightAuthError(`${operation} failed: ${error.message}`, error)
      }
      // A verdict on a valid identity, so never a reason to refresh credentials
      if (error.code === Code.PermissionDenied) {
        return new FlightPermissionError(`${operation} failed: ${error.message}`, error)
      }

      const transportError = this.#wrapTransportError(error, operation, timeoutMs)
      if (transportError !== undefined) {
        return transportError
      }

      const { rawMessage } = error
      const limit =
        error.code === Code.ResourceExhausted
          ? MESSAGE_LIMIT_PATTERN.exec(rawMessage)?.[1]
          : undefined
      if (limit === "readMaxBytes" || limit === "writeMaxBytes") {
        return new FlightMessageSizeError(
          `${operation} failed: ${rawMessage}`,
          limit,
          this.#options[limit] ?? MAX_MESSAGE_BYTES,
          error
        )
      }

      return new FlightServerError(
        `${operation} failed: ${error.message}`,
        STATUS_CODES[error.code],
        rawMessage,
        error,
        statusDetails(error)
      )
    }

    // Generic error wrapping
    return new FlightError(
      `${operation} failed: ${error instanceof Error ? error.message : String(error)}`,
      error
    )
  }
}
