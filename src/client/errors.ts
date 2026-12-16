/**
 * Base error class for all Flight client errors.
 */
export class FlightError extends Error {
  /** Error name for identification. */
  override readonly name: string = "FlightError"
  /** Original error that caused this error, if any. */
  override readonly cause: unknown

  constructor(message: string, cause?: unknown) {
    super(message, { cause })
    this.cause = cause
  }

  /**
   * Type guard to check if an error is a FlightError.
   */
  static isError(error: unknown): error is FlightError {
    return error instanceof FlightError
  }
}

/**
 * Error thrown when a connection to the Flight server fails.
 */
export class FlightConnectionError extends FlightError {
  /** Error name for identification. */
  override readonly name: string = "FlightConnectionError"
  /** URL that failed to connect. */
  readonly url: string

  constructor(message: string, url: string, cause?: unknown) {
    super(message, cause)
    this.url = url
  }

  /**
   * Type guard to check if an error is a FlightConnectionError.
   */
  static override isError(error: unknown): error is FlightConnectionError {
    return error instanceof FlightConnectionError
  }
}

/**
 * Error thrown when the server does not accept the client's credentials
 * (`UNAUTHENTICATED`), or the client cannot obtain any. With an `authProvider`,
 * the client has already refreshed them and retried where it can.
 *
 * A server that knows who is calling but refuses the call answers with a
 * `FlightPermissionError` instead.
 */
export class FlightAuthError extends FlightError {
  /** Error name for identification. */
  override readonly name: string = "FlightAuthError"

  /**
   * Type guard to check if an error is a FlightAuthError.
   */
  static override isError(error: unknown): error is FlightAuthError {
    return error instanceof FlightAuthError
  }
}

/**
 * Error thrown when the server accepts the client's credentials but does not
 * allow the call (`PERMISSION_DENIED`). Fresh credentials for the same identity
 * would not change the answer, so the client neither refreshes nor retries.
 */
export class FlightPermissionError extends FlightError {
  /** Error name for identification. */
  override readonly name: string = "FlightPermissionError"

  /**
   * Type guard to check if an error is a FlightPermissionError.
   */
  static override isError(error: unknown): error is FlightPermissionError {
    return error instanceof FlightPermissionError
  }
}

/**
 * Error thrown when a call runs past its deadline.
 */
export class FlightTimeoutError extends FlightError {
  /** Error name for identification. */
  override readonly name: string = "FlightTimeoutError"
  /**
   * The call's deadline in milliseconds, or 0 when the server reported the
   * deadline exceeded on a call the client set none for.
   */
  readonly timeoutMs: number

  constructor(message: string, timeoutMs: number, cause?: unknown) {
    super(message, cause)
    this.timeoutMs = timeoutMs
  }

  /**
   * Type guard to check if an error is a FlightTimeoutError.
   */
  static override isError(error: unknown): error is FlightTimeoutError {
    return error instanceof FlightTimeoutError
  }
}

/**
 * Error thrown when the server returns an error response.
 */
export class FlightServerError extends FlightError {
  /** Error name for identification. */
  override readonly name: string = "FlightServerError"
  /** gRPC status code from the server. */
  readonly code: string
  /** Additional error details from the server, if provided. */
  readonly details: string | undefined

  constructor(message: string, code: string, details?: string, cause?: unknown) {
    super(message, cause)
    this.code = code
    this.details = details
  }

  /**
   * Type guard to check if an error is a FlightServerError.
   */
  static override isError(error: unknown): error is FlightServerError {
    return error instanceof FlightServerError
  }
}

/**
 * Error thrown when an operation is cancelled.
 */
export class FlightCancelledError extends FlightError {
  /** Error name for identification. */
  override readonly name: string = "FlightCancelledError"

  /**
   * Type guard to check if an error is a FlightCancelledError.
   */
  static override isError(error: unknown): error is FlightCancelledError {
    return error instanceof FlightCancelledError
  }
}

/**
 * Error thrown when the bytes in a Flight data stream are not valid Arrow IPC.
 */
export class FlightDecodeError extends FlightError {
  /** Error name for identification. */
  override readonly name: string = "FlightDecodeError"

  /**
   * Type guard to check if an error is a FlightDecodeError.
   */
  static override isError(error: unknown): error is FlightDecodeError {
    return error instanceof FlightDecodeError
  }
}

/**
 * Error thrown when a message exceeds the client's `readMaxBytes` or
 * `writeMaxBytes` limit.
 */
export class FlightMessageSizeError extends FlightError {
  /** Error name for identification. */
  override readonly name: string = "FlightMessageSizeError"
  /** The option whose limit was exceeded. */
  readonly limit: "readMaxBytes" | "writeMaxBytes"
  /** The configured limit, in bytes. */
  readonly limitBytes: number

  constructor(
    message: string,
    limit: "readMaxBytes" | "writeMaxBytes",
    limitBytes: number,
    cause?: unknown
  ) {
    super(message, cause)
    this.limit = limit
    this.limitBytes = limitBytes
  }

  /**
   * Type guard to check if an error is a FlightMessageSizeError.
   */
  static override isError(error: unknown): error is FlightMessageSizeError {
    return error instanceof FlightMessageSizeError
  }
}
