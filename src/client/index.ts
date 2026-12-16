// Client
export { createFlightClient } from "./create-flight-client.js"
export { createFlightSqlClient } from "./create-flight-sql-client.js"
export { FlightClient } from "./flight-client.js"
export type {
  CatalogReadOptions,
  ExecuteQueryOptions,
  ExecuteUpdateOptions,
  PreparedStatement,
  Transaction,
  UpdateResult
} from "./flight-sql-client.js"
export { FlightSqlClient } from "./flight-sql-client.js"

// Descriptors
export { withDescriptor } from "./descriptor.js"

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
} from "./errors.js"

// IPC utilities
export type {
  DecodedFlightData,
  DecodeFlightDataOptions,
  DecodeTableOptions,
  EncodeFlightDataOptions
} from "./ipc.js"
export {
  createFlightDataFromIpc,
  decodeFlightDataStream,
  decodeFlightDataToTable,
  decodeIpcSchema,
  DEFAULT_MAX_FLIGHT_DATA_BYTES,
  encodeRecordBatchesToFlightData,
  encodeTableToFlightData,
  getSchemaFromFlightData,
  parseIpcMessage
} from "./ipc.js"
export { checkIpcHeader, type IpcStreamState } from "./ipc-bounds.js"
export { type JsonRowsOptions, toJsonRows } from "./json-rows.js"

// Types
export type {
  AuthOptions,
  AuthProvider,
  BasicAuthCredentials,
  CallOptions,
  FlightAction,
  FlightClientOptions,
  FlightCriteria,
  FlightDescriptorInput,
  FlightTicket,
  ResolvedFlightClientOptions,
  TlsOptions
} from "./types.js"
export {
  DEFAULT_IDLE_CONNECTION_TIMEOUT_MS,
  DEFAULT_PING_INTERVAL_MS,
  DEFAULT_PING_TIMEOUT_MS,
  DEFAULT_READ_MAX_BYTES,
  DEFAULT_TIMEOUT_MS,
  DEFAULT_WINDOW_BYTES
} from "./types.js"
export type { Compression } from "@connectrpc/connect/protocol"
