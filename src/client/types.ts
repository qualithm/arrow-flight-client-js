import type * as http2 from "node:http2"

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
 * - `basic`: Uses Flight Handshake RPC with BasicAuth credentials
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
   * Request timeout in milliseconds.
   * @default 30000
   */
  timeoutMs?: number

  /**
   * Authentication options.
   * - `bearer`: Sets Authorization header with Bearer token
   * - `basic`: Uses Flight Handshake RPC with BasicAuth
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
}

/**
 * Resolved configuration with defaults applied.
 */
export type ResolvedFlightClientOptions = Required<Pick<FlightClientOptions, "url" | "timeoutMs">> &
  Pick<FlightClientOptions, "headers" | "auth" | "authProvider" | "tls" | "nodeOptions">

/**
 * Default timeout for Flight client requests (30 seconds).
 */
export const DEFAULT_TIMEOUT_MS = 30_000

/**
 * Applies default values to client options.
 */
export function resolveOptions(options: FlightClientOptions): ResolvedFlightClientOptions {
  return {
    url: options.url,
    headers: options.headers ? { ...options.headers } : undefined,
    timeoutMs: options.timeoutMs ?? DEFAULT_TIMEOUT_MS,
    auth: options.auth,
    authProvider: options.authProvider,
    tls: options.tls,
    nodeOptions: options.nodeOptions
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
