/**
 * Server-side Arrow Flight and Flight SQL client for JavaScript and TypeScript.
 *
 * @packageDocumentation
 */

// Clients
export {
  createFlightClient,
  createFlightSqlClient,
  FlightClient,
  FlightSqlClient
} from "./client/index.js"

// Errors
export {
  FlightAuthError,
  FlightCancelledError,
  FlightConnectionError,
  FlightDecodeError,
  FlightError,
  FlightMessageSizeError,
  FlightPermissionError,
  FlightServerError,
  FlightStatusCode,
  type FlightStatusDetail,
  FlightTimeoutError
} from "./client/index.js"

// IPC utilities
export {
  checkIpcHeader,
  createFlightDataFromIpc,
  decodeFlightDataStream,
  decodeFlightDataToTable,
  decodeIpcSchema,
  encodeRecordBatchesToFlightData,
  encodeTableToFlightData,
  getSchemaFromFlightData,
  parseIpcMessage,
  toJsonRows,
  withDescriptor
} from "./client/index.js"

// Constants
export {
  DEFAULT_IDLE_CONNECTION_TIMEOUT_MS,
  DEFAULT_MAX_FLIGHT_DATA_BYTES,
  DEFAULT_PING_INTERVAL_MS,
  DEFAULT_PING_TIMEOUT_MS,
  DEFAULT_READ_MAX_BYTES,
  DEFAULT_TIMEOUT_MS,
  DEFAULT_WINDOW_BYTES
} from "./client/index.js"

// Client types
export type {
  AuthOptions,
  AuthProvider,
  BasicAuthCredentials,
  CallOptions,
  CatalogReadOptions,
  Compression,
  DecodedFlightData,
  DecodeFlightDataOptions,
  DecodeTableOptions,
  EncodeFlightDataOptions,
  ExecuteQueryOptions,
  ExecuteUpdateOptions,
  FlightAction,
  FlightClientOptions,
  FlightCriteria,
  FlightDescriptorInput,
  FlightTicket,
  IpcStreamState,
  JsonRowsOptions,
  PreparedStatement,
  ResolvedFlightClientOptions,
  TlsOptions,
  Transaction,
  UpdateResult
} from "./client/index.js"

// Re-export generated proto types for advanced usage
export type {
  ActionType,
  FlightData,
  FlightDescriptor,
  FlightEndpoint,
  FlightInfo,
  PollInfo,
  Result,
  SchemaResult,
  Ticket
} from "./gen/arrow/flight/Flight_pb.js"

// Throwaway: proves CI skips on a draft (qualithm/pm#7954).
