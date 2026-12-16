/**
 * Arrow IPC encoding and decoding utilities for Flight data streams.
 *
 * Flight uses Arrow IPC format to transfer data. FlightData messages contain:
 * - `dataHeader`: Arrow IPC message header (schema or record batch header)
 * - `dataBody`: Arrow IPC message body (data buffers)
 */

import {
  type Data,
  DataType,
  type Dictionary,
  makeBuilder,
  makeData,
  makeVector,
  Message,
  RecordBatch,
  RecordBatchReader,
  RecordBatchStreamWriter,
  type Schema,
  Struct,
  Table,
  type TypeMap,
  util
} from "apache-arrow"

import type { FlightData } from "../gen/arrow/flight/Flight_pb.js"
import { FlightDecodeError, FlightError } from "./errors.js"
import { checkIpcHeader, type IpcStreamState, isEndOfStream } from "./ipc-bounds.js"

/**
 * Result of decoding a single FlightData message.
 *
 * @remarks
 * - `schema`: Message contained schema information
 * - `batch`: Message contained a record batch
 * - `empty`: Message contained no data (keep-alive)
 */
export type DecodedFlightData =
  | {
      /** Schema message type. */
      type: "schema"
      /** Decoded Arrow schema. */
      schema: Schema
    }
  | {
      /** Record batch message type. */
      type: "batch"
      /** Decoded Arrow record batch. */
      batch: RecordBatch
    }
  | {
      /** Empty message type (keep-alive). */
      type: "empty"
    }

/**
 * Decode a stream of FlightData messages into Arrow RecordBatches.
 *
 * The first message typically contains the schema. Subsequent messages
 * contain record batches. Each batch is yielded as soon as its message
 * arrives, and the next message is pulled only when the next batch is asked
 * for, so memory holds about one batch at a time. If the stream fails partway,
 * the batches before the failure have already been yielded.
 *
 * @param stream - Async iterable of FlightData messages
 * @yields RecordBatch objects
 * @throws {FlightDecodeError} When the stream's bytes are not valid Arrow IPC
 *
 * @example
 * ```ts
 * const stream = client.doGet(ticket)
 * for await (const batch of decodeFlightDataStream(stream)) {
 *   console.log(`Received batch with ${batch.numRows} rows`)
 * }
 * ```
 */
export async function* decodeFlightDataStream<T extends TypeMap = TypeMap>(
  stream: AsyncIterable<FlightData>
): AsyncGenerator<RecordBatch<T>> {
  const frames = frameIpcStream(stream)
  // Only the decoder's own failures are FlightDecodeErrors; the stream's pass through
  let source: { error: unknown } | undefined
  async function* tracked(): AsyncGenerator<Uint8Array> {
    try {
      yield* frames
    } catch (error) {
      source = { error }
      throw error
    }
  }

  try {
    const reader = await RecordBatchReader.from<T>(tracked())
    for await (const batch of reader) {
      yield batch
    }
  } catch (error) {
    if (source !== undefined) {
      throw source.error
    }
    throw new FlightDecodeError("flight data is not valid arrow ipc", error)
  } finally {
    // The reader lets go of its source without closing it when a batch fails to decode
    await frames.return(undefined)
  }
}

/**
 * Decode a stream of FlightData messages into an Arrow Table.
 *
 * Collects all record batches from the stream and combines them into a single table.
 *
 * @param stream - Async iterable of FlightData messages
 * @returns Arrow Table containing all data from the stream
 *
 * @example
 * ```ts
 * const stream = client.doGet(ticket)
 * const table = await decodeFlightDataToTable(stream)
 * console.log(`Received table with ${table.numRows} rows`)
 * ```
 */
export async function decodeFlightDataToTable<T extends TypeMap = TypeMap>(
  stream: AsyncIterable<FlightData>
): Promise<Table<T>> {
  const batches: RecordBatch<T>[] = []

  for await (const batch of decodeFlightDataStream<T>(stream)) {
    batches.push(batch)
  }

  if (batches.length === 0) {
    throw new Error("no record batches received from stream")
  }

  // Create table from the collected batches
  return new Table<T>(batches)
}

/** Default cap on one FlightData message's header plus body: 2 MiB. */
export const DEFAULT_MAX_FLIGHT_DATA_BYTES = 2 * 1024 * 1024

/**
 * Options for encoding record batches into FlightData messages.
 */
export type EncodeFlightDataOptions = {
  /**
   * The most bytes one FlightData message's header and body may hold
   * together. A record batch over it is sent as row ranges, each with its
   * dictionary columns re-encoded to the values the range uses. Keep it well
   * under the server's gRPC message limit.
   * @default 2097152
   */
  maxFlightDataBytes?: number
}

/**
 * Encode Arrow RecordBatches into FlightData messages for upload.
 *
 * Produces a stream of FlightData messages suitable for DoPut operations.
 * The first message contains the schema, followed by record batch messages.
 * A batch whose messages would exceed `maxFlightDataBytes` is split into row
 * ranges that fit.
 *
 * Every batch must match `schema` exactly: the same field names, types,
 * dictionary ids and nullability, in the same order.
 *
 * @param batches - Async iterable of RecordBatch objects to encode
 * @param schema - Arrow Schema for the data
 * @param options - Message size cap
 * @yields FlightData messages
 * @throws {FlightError} If a batch does not match `schema`, naming the batch
 * and the first field that differs, `maxFlightDataBytes` is not a positive
 * integer, or one row alone encodes to a message over it
 *
 * @example
 * ```ts
 * const batches = [recordBatch1, recordBatch2]
 * const flightData = encodeRecordBatchesToFlightData(batches, schema)
 * for await (const result of client.doPut(flightData)) {
 *   console.log(result.appMetadata)
 * }
 * ```
 */
export async function* encodeRecordBatchesToFlightData(
  batches: AsyncIterable<RecordBatch> | Iterable<RecordBatch>,
  schema: Schema,
  options?: EncodeFlightDataOptions
): AsyncGenerator<FlightData> {
  const maxBytes = resolveMaxFlightDataBytes(options)

  // Collect all batches first (we need to write them as a complete IPC stream)
  const batchArray: RecordBatch[] = []
  for await (const batch of batches) {
    batchArray.push(batch)
  }
  checkBatchSchemas(batchArray, schema)

  const pieces: RecordBatch[] = []
  for (const batch of batchArray) {
    fitBatch(batch, maxBytes, pieces)
  }

  const ipcBytes = writeIpcStream(pieces, schema)

  // The Flight wire contract requires the schema as its own first FlightData
  // message and each record batch (or dictionary delta) as a discrete message.
  // The IPC stream already holds them as separate messages — split at the
  // message boundaries so the server decoder sees one logical message per
  // FlightData rather than an unparseable concatenated blob.
  for (const messageBytes of splitIpcStreamMessages(ipcBytes)) {
    yield createFlightData(messageBytes)
  }
}

/**
 * Check that every batch can be written under `schema`.
 *
 * `RecordBatchWriter.write` drops a batch whose schema differs and one that is
 * not `instanceof` its own copy of apache-arrow's RecordBatch, so both would
 * otherwise upload fewer rows than the caller gave, with no error.
 *
 * @internal Not part of the package's public API
 * @throws {FlightError} Naming the first batch that does not match, and how
 */
export function checkBatchSchemas(batches: readonly RecordBatch[], schema: Schema): void {
  batches.forEach((batch: unknown, index) => {
    if (!(batch instanceof RecordBatch)) {
      throw new FlightError(
        `record batch ${String(index)} came from a different copy of apache-arrow than this client uses. Ensure a single apache-arrow instance is installed`
      )
    }
    if (!util.compareSchemas(schema, batch.schema)) {
      throw new FlightError(
        `record batch ${String(index)} does not match the schema: ${schemaDifference(batch.schema, schema)}`
      )
    }
  })
}

/** Describe the first field in which a batch's schema differs from the declared one. */
function schemaDifference(actual: Schema, declared: Schema): string {
  const index = declared.fields.findIndex(
    (field, i) => !util.compareFields(field, actual.fields.at(i))
  )
  const expected = declared.fields.at(index)
  const found = actual.fields.at(index)
  if (index === -1 || expected === undefined || found === undefined) {
    return `it has ${String(actual.fields.length)} fields, the schema declares ${String(declared.fields.length)}`
  }
  if (found.name !== expected.name) {
    return `field ${String(index)} is named "${found.name}", the schema declares "${expected.name}"`
  }
  if (found.nullable !== expected.nullable) {
    const nullability = (nullable: boolean): string => (nullable ? "nullable" : "not nullable")
    return `nullability differs for field "${found.name}": it is ${nullability(found.nullable)}, the schema declares ${nullability(expected.nullable)}`
  }
  return `field "${found.name}" has type ${typeName(found.type as DataType)}, the schema declares ${typeName(expected.type as DataType)}`
}

/** A type's name, with the dictionary id its own `toString` leaves out. */
function typeName(type: DataType): string {
  const name = String(type as unknown)
  return DataType.isDictionary(type) ? `${name} with id ${String(type.id)}` : name
}

/**
 * Encode an Arrow Table into FlightData messages for upload.
 *
 * @param table - Arrow Table to encode
 * @param options - Message size cap
 * @yields FlightData messages
 * @throws {FlightError} If `maxFlightDataBytes` is not a positive integer, or
 * one row alone encodes to a message over it
 */
export async function* encodeTableToFlightData(
  table: Table,
  options?: EncodeFlightDataOptions
): AsyncGenerator<FlightData> {
  yield* encodeRecordBatchesToFlightData(table.batches, table.schema, options)
}

function resolveMaxFlightDataBytes(options: EncodeFlightDataOptions | undefined): number {
  const maxBytes = options?.maxFlightDataBytes ?? DEFAULT_MAX_FLIGHT_DATA_BYTES
  if (!Number.isSafeInteger(maxBytes) || maxBytes < 1) {
    throw new FlightError(`maxFlightDataBytes must be a positive integer, got ${String(maxBytes)}`)
  }
  return maxBytes
}

/** Write `batches` as one Arrow IPC stream, schema first. */
function writeIpcStream(batches: readonly RecordBatch[], schema: Schema): Uint8Array {
  const writer = new RecordBatchStreamWriter()
  writer.reset(undefined, schema)
  for (const batch of batches) {
    writer.write(batch)
  }
  writer.finish()
  return writer.toUint8Array(true)
}

/** The largest message `batch` encodes to on its own, its dictionaries included and its schema not. */
function largestMessageBytes(batch: RecordBatch): number {
  let largest = 0
  let first = true
  for (const messageBytes of splitIpcStreamMessages(writeIpcStream([batch], batch.schema))) {
    if (first) {
      first = false
      continue
    }
    const { header, body } = parseIpcMessage(messageBytes)
    largest = Math.max(largest, header.length + body.length)
  }
  return largest
}

/**
 * Append `batch` to `out`, or, when one of its messages is over `maxBytes`,
 * halves of it with their dictionaries re-encoded, split again until each fits.
 */
function fitBatch(batch: RecordBatch, maxBytes: number, out: RecordBatch[]): void {
  const largest = largestMessageBytes(batch)
  if (largest <= maxBytes) {
    out.push(batch)
    return
  }
  if (batch.numRows <= 1) {
    throw new FlightError(
      `one row encodes to a ${String(largest)}-byte flight data message, over maxFlightDataBytes ${String(maxBytes)}`
    )
  }
  const middle = Math.ceil(batch.numRows / 2)
  fitBatch(compactDictionaries(batch.slice(0, middle)), maxBytes, out)
  fitBatch(compactDictionaries(batch.slice(middle)), maxBytes, out)
}

/**
 * `batch` with each top-level dictionary column re-encoded to hold only the
 * values its rows use, so a slice no longer carries the whole dictionary.
 */
function compactDictionaries(batch: RecordBatch): RecordBatch {
  const { fields } = batch.schema
  if (!fields.some((field) => DataType.isDictionary(field.type))) {
    return batch
  }
  const children = fields.map((field, i) => {
    const child = batch.data.children[i]
    return DataType.isDictionary(field.type) ? compactDictionary(child as Data<Dictionary>) : child
  })
  return new RecordBatch(
    batch.schema,
    makeData({ type: new Struct(fields), length: batch.numRows, nullCount: 0, children })
  )
}

function compactDictionary(data: Data<Dictionary>): Data<Dictionary> {
  const { type } = data
  const { dictionary } = data
  if (dictionary === undefined) {
    return data
  }
  const indices = makeBuilder({ type: type.indices, nullValues: [null, undefined] })
  const remap = new Map<number, number>()
  const used: number[] = []
  for (const key of makeVector(data.clone(type.indices))) {
    if (key === null) {
      indices.append(null)
      continue
    }
    const oldKey = key
    let newKey = remap.get(oldKey)
    if (newKey === undefined) {
      newKey = used.length
      remap.set(oldKey, newKey)
      used.push(oldKey)
    }
    indices.append(newKey)
  }
  const values = makeBuilder({ type: type.dictionary as DataType, nullValues: [null, undefined] })
  for (const oldKey of used) {
    values.append(dictionary.get(oldKey) as unknown)
  }
  const compacted = indices.finish().flush().clone(type)
  compacted.dictionary = values.finish().toVector()
  return compacted
}

/**
 * The Arrow IPC stream a Flight stream's messages make up, in chunks: for each
 * message the continuation marker and metadata size, the metadata padded to 8
 * bytes, and the body.
 *
 * @throws {FlightDecodeError} When a header's lengths don't fit its message
 */
async function* frameIpcStream(stream: AsyncIterable<FlightData>): AsyncGenerator<Uint8Array> {
  const bounds: IpcStreamState = {}

  for await (const { dataHeader, dataBody } of stream) {
    if (dataHeader.length === 0 && dataBody.length === 0) {
      continue
    }
    checkIpcHeader(dataHeader, dataBody, bounds)
    if (isEndOfStream(dataHeader)) {
      // The Flight stream's own end ends it; another endpoint's messages may follow
      continue
    }

    const alignment = 8
    const metadataPaddedLength = Math.ceil(dataHeader.length / alignment) * alignment
    const prefix = new Uint8Array(8)
    const view = new DataView(prefix.buffer)
    view.setUint32(0, 0xffffffff, true)
    // Readers take the body from right after this many bytes, so it counts the padding
    view.setInt32(4, metadataPaddedLength, true)

    yield prefix
    yield dataHeader
    if (metadataPaddedLength > dataHeader.length) {
      yield new Uint8Array(metadataPaddedLength - dataHeader.length)
    }
    yield dataBody
    // A read that empties apache-arrow's buffer first waits for another chunk; give it
    // one, so it never waits for the next message to hand over this one
    yield new Uint8Array(0)
  }
}

/**
 * Create a FlightData message from raw IPC bytes.
 *
 * Parses the IPC message to extract header and body components,
 * creating a properly structured FlightData message.
 *
 * @param ipcBytes - Raw Arrow IPC bytes from RecordBatchStreamWriter
 * @returns FlightData message with separated header and body
 */
export function createFlightDataFromIpc(ipcBytes: Uint8Array): FlightData {
  // Parse the IPC message to extract header and body
  const { header, body } = parseIpcMessage(ipcBytes)

  return {
    $typeName: "arrow.flight.protocol.FlightData" as const,
    flightDescriptor: undefined,
    dataHeader: header,
    appMetadata: new Uint8Array(),
    dataBody: body
  }
}

// Internal alias for backward compatibility
const createFlightData = createFlightDataFromIpc

/**
 * Parse an IPC message into header and body components.
 *
 * Arrow IPC format:
 * - 4 bytes: continuation marker (0xFFFFFFFF)
 * - 4 bytes: metadata size (little-endian)
 * - N bytes: metadata (FlatBuffer, padded to 8-byte boundary)
 * - M bytes: body (data buffers)
 *
 * @internal Exported for testing purposes
 * @param ipcBytes - Raw IPC message bytes
 * @returns Object with header and body Uint8Arrays
 */
export function parseIpcMessage(ipcBytes: Uint8Array): { header: Uint8Array; body: Uint8Array } {
  if (ipcBytes.length < 8) {
    return { header: new Uint8Array(), body: ipcBytes }
  }

  const view = new DataView(ipcBytes.buffer, ipcBytes.byteOffset)

  // Check for continuation marker
  const marker = view.getUint32(0, true)
  if (marker !== 0xffffffff) {
    // No continuation marker - might be a different format
    return { header: ipcBytes, body: new Uint8Array() }
  }

  // Read metadata size
  const metadataSize = view.getInt32(4, true)
  if (metadataSize <= 0) {
    // End-of-stream marker
    return { header: new Uint8Array(), body: new Uint8Array() }
  }

  // Calculate padded metadata size (8-byte aligned)
  const alignment = 8
  const metadataPaddedSize = Math.ceil(metadataSize / alignment) * alignment

  // Extract header (metadata) and body
  const headerStart = 8
  const headerEnd = headerStart + metadataSize
  const bodyStart = 8 + metadataPaddedSize

  const header = ipcBytes.slice(headerStart, headerEnd)
  const body = bodyStart < ipcBytes.length ? ipcBytes.slice(bodyStart) : new Uint8Array()

  return { header, body }
}

/**
 * Split a concatenated Arrow IPC stream into its individual messages.
 *
 * `RecordBatchStreamWriter.toUint8Array()` returns the schema and every batch
 * as one buffer; each is a discrete `[continuation, metadata-size, metadata,
 * body]` record. Flight requires one `FlightData` per message, so we walk the
 * stream frame by frame: read the continuation marker and metadata size, decode
 * the flatbuffer to learn the body length, and step past header + body. The
 * zero-length end-of-stream marker terminates the walk and is not yielded.
 *
 * @internal Exported for testing purposes
 * @param ipcBytes - The full IPC stream bytes
 * @yields Each individual IPC message's bytes
 */
export function* splitIpcStreamMessages(ipcBytes: Uint8Array): Generator<Uint8Array> {
  const CONTINUATION = 0xffffffff
  const alignment = 8
  const view = new DataView(ipcBytes.buffer, ipcBytes.byteOffset, ipcBytes.byteLength)

  let offset = 0
  while (offset + 8 <= ipcBytes.byteLength) {
    if (view.getUint32(offset, true) !== CONTINUATION) {
      break
    }
    const metadataSize = view.getInt32(offset + 4, true)
    if (metadataSize <= 0) {
      // End-of-stream marker.
      break
    }
    const metadataPaddedSize = Math.ceil(metadataSize / alignment) * alignment
    const headerStart = offset + 8
    const bodyStart = headerStart + metadataPaddedSize

    // The body length lives in the message's own flatbuffer header.
    const message = Message.decode(ipcBytes.slice(headerStart, headerStart + metadataSize))
    const { bodyLength } = message
    const messageEnd = bodyStart + bodyLength

    yield ipcBytes.slice(offset, messageEnd)
    offset = messageEnd
  }
}

/**
 * Get the schema from a FlightData stream.
 *
 * Reads only up to the schema, the stream's first message with content, then
 * closes the stream. The batches after it are not downloaded, so the stream
 * cannot be decoded afterwards.
 *
 * @param stream - Async iterable of FlightData messages
 * @returns The Arrow Schema, or undefined if the stream ends with no message
 * @throws {FlightDecodeError} When the first message is not a valid schema
 */
export async function getSchemaFromFlightData(
  stream: AsyncIterable<FlightData>
): Promise<Schema | undefined> {
  for await (const { dataHeader, dataBody } of stream) {
    if (dataHeader.length === 0 && dataBody.length === 0) {
      continue
    }
    checkIpcHeader(dataHeader, dataBody)
    return decodeSchemaHeader(dataHeader)
  }

  return undefined
}

/** Decodes an IPC message header that must hold a schema. */
function decodeSchemaHeader(dataHeader: Uint8Array): Schema {
  let schema: unknown
  try {
    const message = Message.decode(dataHeader)
    schema = message.isSchema() ? message.header() : undefined
  } catch (error) {
    throw new FlightDecodeError("flight data is not valid arrow ipc", error)
  }
  if (schema === undefined) {
    throw new FlightDecodeError("flight data stream does not start with a schema")
  }
  return schema as Schema
}
