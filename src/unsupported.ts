/**
 * What a browser or Worker bundler gets in place of the package, which needs `node:http2`. Loading
 * it throws, before any import of the real modules can fail with an error that names no cause.
 *
 * @packageDocumentation
 */

import { FlightError as RefusalError } from "./client/errors.js"

function refuse(): never {
  throw new RefusalError(
    "@qualithm/arrow-flight-client cannot run in a browser or Worker: it needs node:http2. Use it on a server running Node.js, Bun or Deno"
  )
}

const refused = refuse()

// Every value the package exports, by name, so an import of one links and reaches the error
export {
  refused as asyncIterable,
  refused as batchesToFlightData,
  refused as checkIpcHeader,
  refused as cmdDescriptor,
  refused as collectFlightData,
  refused as concatStreams,
  refused as createEmptyFlightData,
  refused as createFlightClient,
  refused as createFlightDataFromIpc,
  refused as createFlightSqlClient,
  refused as createFloatTable,
  refused as createIntegerTable,
  refused as createStringTable,
  refused as createTestBatch,
  refused as createTestTable,
  refused as decodeFlightDataStream,
  refused as decodeFlightDataToTable,
  refused as decodeIpcSchema,
  refused as DEFAULT_IDLE_CONNECTION_TIMEOUT_MS,
  refused as DEFAULT_MAX_FLIGHT_DATA_BYTES,
  refused as DEFAULT_PING_INTERVAL_MS,
  refused as DEFAULT_PING_TIMEOUT_MS,
  refused as DEFAULT_READ_MAX_BYTES,
  refused as DEFAULT_TIMEOUT_MS,
  refused as DEFAULT_WINDOW_BYTES,
  refused as delayedIterable,
  refused as emptyStream,
  refused as encodeRecordBatchesToFlightData,
  refused as encodeTableToFlightData,
  refused as errorAfter,
  refused as FlightAuthError,
  refused as FlightCancelledError,
  refused as FlightClient,
  refused as FlightConnectionError,
  refused as FlightDataSchema,
  refused as FlightDecodeError,
  refused as FlightDescriptor_DescriptorType,
  refused as FlightDescriptorSchema,
  refused as FlightEndpointSchema,
  refused as FlightError,
  refused as FlightInfoSchema,
  refused as FlightMessageSizeError,
  refused as FlightPermissionError,
  refused as FlightServerError,
  refused as FlightSqlClient,
  refused as FlightStatusCode,
  refused as FlightTimeoutError,
  refused as getSchemaFromFlightData,
  refused as parseIpcMessage,
  refused as pathDescriptor,
  refused as tableToFlightData,
  refused as TicketSchema,
  refused as toJsonRows,
  refused as withDescriptor
}
