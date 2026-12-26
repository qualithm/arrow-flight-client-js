// Kept in the published types, which name node:http2 and Buffer
/// <reference types="node" preserve="true" />

import type * as http2 from "node:http2"

import type { Compression } from "@connectrpc/connect/protocol"

/**
 * TLS options for mTLS authentication.
 * These are passed directly to Node.js HTTP/2 client.
 */
export type TlsOptions = {
  /**
   * Client certificate (PEM format).
   */
  cert?: string | Buffer

  /**
   * Client private key (PEM format).
   */
  key?: string | Buffer

  /**
   * CA certificate(s) for server verification (PEM format).
   * If not provided, uses default system CA.
   */
  ca?: string | Buffer | (string | Buffer)[]

  /**
   * Passphrase for the private key.
   */
  passphrase?: string

  /**
   * Whether to reject unauthorized certificates.
   * @default true
   */
  rejectUnauthorized?: boolean
}

/**
 * Basic authentication credentials for Flight Handshake.
 */
export type BasicAuthCredentials = {
  /** Username for authentication. */
  username: string
  /** Password for authentication. */
  password: string
}

/**
 * Authentication options for Flight client.
 * Only one authentication method should be specified.
 *
 * @remarks
 * - `bearer`: Sets Authorization header with Bearer token
 * - `basic`: Uses Flight Handshake RPC with BasicAuth credentials. The client
 *   runs the handshake before its first call, and again when the server rejects
 *   the session as unauthenticated
 * - `none`: No authentication
 */
export type AuthOptions =
  | {
      /** Bearer token authentication type. */
      type: "bearer"
      /** Bearer token value. */
      token: string
    }
  | {
      /** Basic authentication type using Flight Handshake. */
      type: "basic"
      /** Username and password credentials. */
      credentials: BasicAuthCredentials
    }
  | {
      /** No authentication. */
      type: "none"
    }

/**
 * Resolves credentials on demand, so a client can adopt a rotated credential
 * without being reconstructed.
 *
 * @remarks
 * The client calls this before its first request and again whenever the server
 * rejects a call as unauthenticated. Between those points the resolved
 * credential is cached, so the provider is not consulted per request.
 *
 * @returns The credentials to authenticate with.
 */
export type AuthProvider = () => AuthOptions | Promise<AuthOptions>

/**
 * Configuration options for creating a Flight client.
 */
export type FlightClientOptions = {
  /**
   * The base URL of the Flight server.
   * Should include protocol (http:// or https://).
   * @example "https://flight.example.com:8815"
   */
  url: string

  /**
   * Optional headers to include with every request.
   * Useful for custom metadata. For authentication, prefer using the `auth` option.
   * When the client sends a bearer or session token, it replaces any
   * `authorization` header here, whatever its case.
   */
  headers?: Record<string, string>

  /**
   * Returns headers for one call, such as the `traceparent` of the request
   * being served. Called as each call is sent, handshakes included, and again
   * when one is retried. A streaming call is sent when its iteration starts, so
   * that is where a value held in an `AsyncLocalStorage` is read. They replace
   * any in `headers` of the same name, whatever its case; a bearer or session
   * token the client sends still replaces an `authorization` header here. Like
   * `headers`, they also go to every server `fetchEndpoint` reads from.
   * @example () => ({ traceparent: currentTraceparent() })
   */
  callHeaders?: () => Record<string, string>

  /**
   * Deadline in milliseconds for each unary call (`getFlightInfo`,
   * `pollFlightInfo`, `getSchema`) and for `handshake`. A call that runs past
   * it rejects with a `FlightTimeoutError`. `0` turns the deadline off.
   *
   * Streaming calls (`doGet`, `doPut`, `doAction`, `listFlights`,
   * `listActions`) take no default deadline, so a long transfer is never cut
   * off; bound one with a per-call `signal` or `timeoutMs` in its
   * `CallOptions`. The keepalive ping fails a stream whose connection stops
   * answering.
   * @default 30000
   */
  timeoutMs?: number

  /**
   * How often, in milliseconds, the client pings a connection with calls in
   * flight that has received nothing in that time. A ping unanswered within
   * `pingTimeoutMs` closes the connection and fails its calls with a
   * `FlightConnectionError`.
   * @default 30000
   */
  pingIntervalMs?: number

  /**
   * How long, in milliseconds, to wait for a ping answer before closing the
   * connection.
   * @default 15000
   */
  pingTimeoutMs?: number

  /**
   * How long, in milliseconds, a connection with no calls stays open before
   * the client closes it.
   * @default 900000 (15 minutes)
   */
  idleConnectionTimeoutMs?: number

  /**
   * Authentication options.
   * - `bearer`: Sets Authorization header with Bearer token
   * - `basic`: Uses Flight Handshake RPC with BasicAuth, run before the first
   *   call and again when the server rejects the session as unauthenticated
   * - `none`: No authentication (default)
   */
  auth?: AuthOptions

  /**
   * Resolves credentials on demand, for credentials that rotate during the
   * lifetime of the client.
   *
   * Takes precedence over `auth`. The provider resolves before the first call,
   * and from then on only its credentials are sent: a bearer token in `auth`
   * is not sent on any call or Handshake, even when the provider resolves to
   * `none` or basic auth.
   */
  authProvider?: AuthProvider

  /**
   * TLS options for mTLS authentication.
   * Passed to the underlying Node.js HTTP/2 client.
   *
   * Requires an `https://` `url`: the client constructor throws a `FlightError`
   * otherwise, since an `http://` URL would ignore these options and send
   * credentials in plaintext.
   */
  tls?: TlsOptions

  /**
   * Additional Node.js HTTP/2 session options.
   * Advanced use only.
   */
  nodeOptions?: http2.ClientSessionOptions | http2.SecureClientSessionOptions

  /**
   * HTTP/2 receive window, in bytes, for each connection: how much response
   * data all streams on a connection together may have in flight. Read
   * throughput is capped near this many bytes per round trip, shared by
   * every concurrent call. Must be an integer from 65535 to 2147483647.
   * @default 16777216 (16 MiB)
   */
  connectionWindowBytes?: number

  /**
   * HTTP/2 receive window, in bytes, for each stream. Overrides
   * `nodeOptions.settings.initialWindowSize`. Must be an integer from 65535
   * to 2147483647.
   * @default 16777216 (16 MiB)
   */
  streamWindowBytes?: number

  /**
   * Largest single message, in bytes, the client accepts from the server.
   *
   * Checked against each message's length prefix before its body is buffered,
   * and against the decompressed size of a compressed message. A larger
   * message fails the call with a `FlightMessageSizeError`. Must be an
   * integer from 1 to 4294967295.
   * @default 67108864 (64 MiB)
   */
  readMaxBytes?: number

  /**
   * Largest single message, in bytes, the client sends to the server.
   *
   * A larger message fails the call with a `FlightMessageSizeError` before it
   * is sent. Must be an integer from 1 to 4294967295.
   * @default 4294967295
   */
  writeMaxBytes?: number

  /**
   * Compression applied to request messages, such as `compressionGzip` from
   * `@connectrpc/connect-node`.
   * @default undefined (requests are sent uncompressed)
   */
  sendCompression?: Compression

  /**
   * Compression the client accepts on response messages, most preferred first.
   * Pass an empty array to accept only uncompressed responses.
   * @default [gzip, brotli]
   */
  acceptCompression?: Compression[]
}

/**
 * Resolved configuration with defaults applied.
 */
export type ResolvedFlightClientOptions = Required<
  Pick<
    FlightClientOptions,
    | "url"
    | "timeoutMs"
    | "readMaxBytes"
    | "connectionWindowBytes"
    | "streamWindowBytes"
    | "pingIntervalMs"
    | "pingTimeoutMs"
    | "idleConnectionTimeoutMs"
  >
> &
  Pick<
    FlightClientOptions,
    | "headers"
    | "callHeaders"
    | "auth"
    | "authProvider"
    | "tls"
    | "nodeOptions"
    | "writeMaxBytes"
    | "sendCompression"
    | "acceptCompression"
  >

/**
 * Default timeout for Flight client requests (30 seconds).
 */
export const DEFAULT_TIMEOUT_MS = 30_000

/** Default interval between keepalive pings on a connection with calls in flight (30 seconds). */
export const DEFAULT_PING_INTERVAL_MS = 30_000

/** Default wait for a keepalive ping answer (15 seconds). */
export const DEFAULT_PING_TIMEOUT_MS = 15_000

/** Default time an unused connection stays open (15 minutes). */
export const DEFAULT_IDLE_CONNECTION_TIMEOUT_MS = 15 * 60_000

/** Default HTTP/2 receive window for each connection and each stream (16 MiB). */
export const DEFAULT_WINDOW_BYTES = 16 * 1024 * 1024

/**
 * Default cap on a single message read from the server (64 MiB).
 */
export const DEFAULT_READ_MAX_BYTES = 64 * 1024 * 1024

/** The largest message size the transport supports, and the `writeMaxBytes` default. */
export const MAX_MESSAGE_BYTES = 0xffffffff

/**
 * Applies default values to client options.
 */
export function resolveOptions(options: FlightClientOptions): ResolvedFlightClientOptions {
  return {
    url: options.url,
    headers: options.headers ? { ...options.headers } : undefined,
    callHeaders: options.callHeaders,
    timeoutMs: options.timeoutMs ?? DEFAULT_TIMEOUT_MS,
    pingIntervalMs: options.pingIntervalMs ?? DEFAULT_PING_INTERVAL_MS,
    pingTimeoutMs: options.pingTimeoutMs ?? DEFAULT_PING_TIMEOUT_MS,
    idleConnectionTimeoutMs: options.idleConnectionTimeoutMs ?? DEFAULT_IDLE_CONNECTION_TIMEOUT_MS,
    auth: options.auth,
    authProvider: options.authProvider,
    tls: options.tls,
    nodeOptions: options.nodeOptions,
    readMaxBytes: options.readMaxBytes ?? DEFAULT_READ_MAX_BYTES,
    connectionWindowBytes: options.connectionWindowBytes ?? DEFAULT_WINDOW_BYTES,
    streamWindowBytes: options.streamWindowBytes ?? DEFAULT_WINDOW_BYTES,
    writeMaxBytes: options.writeMaxBytes,
    sendCompression: options.sendCompression,
    acceptCompression: options.acceptCompression
  }
}

/**
 * Descriptor for a Flight — either a path or a command.
 *
 * @remarks
 * - `path`: Identifies a dataset by hierarchical path (e.g., ["database", "table"])
 * - `cmd`: Identifies a dataset by an opaque command (e.g., serialised SQL query)
 */
export type FlightDescriptorInput =
  | {
      /** Path-based descriptor type. */
      type: "path"
      /** Hierarchical path segments identifying the dataset. */
      path: string[]
    }
  | {
      /** Command-based descriptor type. */
      type: "cmd"
      /** Opaque command bytes (e.g., serialised SQL query). */
      cmd: Uint8Array
    }

/**
 * Criteria for listing flights.
 */
export type FlightCriteria = {
  /** Filter expression (server-specific) */
  expression?: Uint8Array
}

/**
 * Ticket for retrieving a specific flight stream.
 */
export type FlightTicket = {
  /** Opaque ticket bytes returned by the server in FlightEndpoint. */
  ticket: Uint8Array
}

/**
 * Action request for DoAction RPC.
 */
export type FlightAction = {
  /** Action type identifier (e.g., "DropDataset", "CancelFlightInfo"). */
  type: string
  /** Optional action body containing serialised parameters. */
  body?: Uint8Array
}

/**
 * Options for a single call.
 */
export type CallOptions = {
  /**
   * Cancels the call when aborted. The call rejects with a
   * `FlightCancelledError`, including when the signal comes from
   * `AbortSignal.timeout()`.
   */
  signal?: AbortSignal

  /**
   * Deadline for this call, in milliseconds. Past it the call rejects with a
   * `FlightTimeoutError`. Overrides the client's `timeoutMs` on a unary call;
   * on a streaming call it bounds the whole stream. `0` turns the deadline off.
   */
  timeoutMs?: number
}
