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
  type Field,
  makeBuilder,
  makeData,
  makeVector,
  Message,
  RecordBatch,
  RecordBatchReader,
  RecordBatchStreamWriter,
  Schema,
  Struct,
  Table,
  Type,
  type TypeMap,
  util
} from "apache-arrow"

import type { FlightData } from "../gen/arrow/flight/Flight_pb.js"
import { FlightDecodeError, FlightError } from "./errors.js"
import { checkIpcHeader, type IpcStreamState, isEndOfStream } from "./ipc-bounds.js"
import { checkBatchValues } from "./ipc-values.js"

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
 * Options for decoding FlightData messages.
 */
export type DecodeFlightDataOptions = {
  /**
   * Check the offsets of every string, binary, list and map column and the
   * indices of every dictionary column, so corrupt ones fail with a
   * `FlightDecodeError` instead of decoding into wrong values. It reads each
   * offset and index once per batch. Turn it off only for a server you
   * trust, when that cost matters.
   * @default true
   */
  validateValues?: boolean
}

/**
 * Options for decoding FlightData messages into a Table.
 */
export type DecodeTableOptions = DecodeFlightDataOptions & {
  /**
   * The schema the stream should have, such as `decodeIpcSchema` gives for a
   * `FlightInfo`. It becomes the schema of the empty Table a stream with no
   * messages decodes to. A stream whose own schema has other field names, or
   * other kinds of type, is refused; nullability, widths and dictionary
   * encoding may differ, since servers describe those loosely.
   */
  schema?: Schema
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
 * @param options - Whether to validate the decoded values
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
  stream: AsyncIterable<FlightData>,
  options?: DecodeFlightDataOptions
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
    const checked = new WeakSet<Data>()
    for await (const batch of reader) {
      if (options?.validateValues !== false) {
        checkBatchValues(batch, checked)
      }
      yield batch
    }
  } catch (error) {
    if (source !== undefined) {
      throw source.error
    }
    if (FlightDecodeError.isError(error)) {
      throw error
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
 * @param options - The expected schema, and whether to validate the decoded values
 * @returns Arrow Table containing all data from the stream
 * @throws {FlightDecodeError} When the stream's bytes are not valid Arrow IPC,
 * its schema disagrees with `options.schema`, or it has no messages and no
 * `options.schema` is given
 *
 * @example
 * ```ts
 * const stream = client.doGet(ticket)
 * const table = await decodeFlightDataToTable(stream)
 * console.log(`Received table with ${table.numRows} rows`)
 * ```
 */
export async function decodeFlightDataToTable<T extends TypeMap = TypeMap>(
  stream: AsyncIterable<FlightData>,
  options?: DecodeTableOptions
): Promise<Table<T>> {
  return tableFromBatches(decodeFlightDataStream<T>(stream, options), options?.schema)
}

/**
 * Collect decoded batches into one Table. Batches whose schemas differ only in
 * nullability take the widest, with each such field nullable.
 *
 * @internal Not part of the package's public API
 * @param batches - The decoded batches
 * @param schema - The schema the batches should have, and of the empty Table
 * no batches decode to
 * @returns The Table
 * @throws {FlightDecodeError} When a batch's schema disagrees with `schema` or
 * with another batch's, or there are no batches and no `schema`
 */
export async function tableFromBatches<T extends TypeMap = TypeMap>(
  batches: AsyncIterable<RecordBatch<T>>,
  schema?: Schema
): Promise<Table<T>> {
  const collected: RecordBatch<T>[] = []
  let widest: Schema | undefined
  for await (const batch of batches) {
    if (batch.schema !== widest) {
      if (schema !== undefined) {
        checkStreamSchema(batch.schema, schema)
      }
      widest = widest === undefined ? batch.schema : (widenSchema(widest, batch.schema) ?? widest)
    }
    collected.push(batch)
  }

  if (widest === undefined) {
    if (schema === undefined) {
      throw new FlightDecodeError("no record batches received from stream, and no schema given")
    }
    return new Table<T>(schema as Schema<T>)
  }
  const final = widest
  try {
    return new Table<T>(collected.map((batch) => withSchema(batch, final)))
  } catch (error) {
    throw new FlightDecodeError("record batches in the result have different schemas", error)
  }
}

/**
 * The schema both `a` and `b` fit when they differ at most in nullability:
 * each field nullable in either is nullable.
 *
 * @internal Not part of the package's public API
 * @returns The widened schema, or undefined when the field names or types differ
 */
export function widenSchema(a: Schema, b: Schema): Schema | undefined {
  if (a.fields.length !== b.fields.length) {
    return undefined
  }
  let widened = false
  const fields: Field[] = []
  for (const [i, field] of a.fields.entries()) {
    const other = b.fields[i]
    if (
      field.name !== other.name ||
      !util.compareTypes(field.type as DataType, other.type as DataType)
    ) {
      return undefined
    }
    if (other.nullable && !field.nullable) {
      widened = true
      fields.push(field.clone({ nullable: true }))
    } else {
      fields.push(field)
    }
  }
  return widened ? new Schema(fields, a.metadata) : a
}

/**
 * `batch` under `schema`, when `schema` differs from its own at most by more
 * fields being nullable.
 *
 * @internal Not part of the package's public API
 */
export function withSchema<T extends TypeMap>(
  batch: RecordBatch<T>,
  schema: Schema
): RecordBatch<T> {
  if (batch.schema === schema || widenSchema(schema, batch.schema) !== schema) {
    return batch
  }
  return new RecordBatch<T>(schema as Schema<T>, batch.data)
}

/**
 * Check that a stream holds the columns its `FlightInfo` promised.
 *
 * @throws {FlightDecodeError} Naming the first field that differs
 */
function checkStreamSchema(actual: Schema, expected: Schema): void {
  const describe = ({ fields }: Schema): string =>
    fields.map((field) => `${field.name}: ${String(field.type as unknown)}`).join(", ")
  const agrees =
    actual.fields.length === expected.fields.length &&
    actual.fields.every((field, i) => {
      const other = expected.fields[i]
      return (
        field.name === other.name &&
        typeKind(field.type as DataType) === typeKind(other.type as DataType)
      )
    })
  if (!agrees) {
    throw new FlightDecodeError(
      `flight data has schema (${describe(actual)}), expected (${describe(expected)})`
    )
  }
}

/** A type's kind without its parameters, the same for any encoding of the same values. */
function typeKind(type: DataType): Type {
  if (DataType.isDictionary(type)) {
    return typeKind(type.dictionary as DataType)
  }
  if (DataType.isLargeUtf8(type)) {
    return Type.Utf8
  }
  return DataType.isLargeBinary(type) ? Type.Binary : type.typeId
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
 * Each batch is encoded when it is asked for, and the next is pulled from
 * `batches` only after it has been sent, so an upload holds one batch at a time
 * and a source with no end starts uploading at once.
 * A batch whose messages would exceed `maxFlightDataBytes` is split into row
 * ranges that fit.
 *
 * Every batch must match `schema` exactly: the same field names, types,
 * dictionary ids and nullability, in the same order. An array is checked whole
 * before the first message; a lazy source's batches are checked as they arrive.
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

  // A caller that holds every batch already hears of a bad one before any is sent
  if (Array.isArray(batches)) {
    checkBatchSchemas(batches as RecordBatch[], schema)
  }

  // The Flight wire contract requires the schema as its own first FlightData
  // message and each record batch (or dictionary delta) as a discrete message,
  // never a concatenated IPC stream.
  for (const message of encodeIpcStream(schema)) {
    yield message
  }

  const sent: SentDictionaries = new Map()
  let index = 0
  for await (const batch of batches) {
    checkBatchSchema(batch, schema, index++)
    for (const piece of encodeBatch(batch, maxBytes)) {
      yield* unsentMessages(piece, sent)
    }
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
  batches.forEach((batch, index) => {
    checkBatchSchema(batch, schema, index)
  })
}

function checkBatchSchema(batch: unknown, schema: Schema, index: number): void {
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

/** The messages of one Arrow IPC stream: the schema, then `batch`'s dictionaries and `batch` itself. */
function encodeIpcStream(schema: Schema, batch?: RecordBatch): FlightData[] {
  const writer = new RecordBatchStreamWriter()
  writer.reset(undefined, schema)
  if (batch !== undefined) {
    writer.write(batch)
  }
  writer.finish()
  return Array.from(splitIpcStreamMessages(writer.toUint8Array(true)), createFlightData)
}

/** A record batch and the messages it encodes to: its dictionaries, then the batch. */
type EncodedBatch = { batch: RecordBatch; messages: FlightData[] }

/**
 * Encode `batch`, or, when one of its messages is over `maxBytes`, halves of it
 * with their dictionaries re-encoded, split again until each fits.
 */
function* encodeBatch(batch: RecordBatch, maxBytes: number): Generator<EncodedBatch> {
  const [, ...messages] = encodeIpcStream(batch.schema, batch)
  const largest = messages.reduce(
    (max, { dataHeader, dataBody }) => Math.max(max, dataHeader.length + dataBody.length),
    0
  )
  if (largest <= maxBytes) {
    yield { batch, messages }
    return
  }
  if (batch.numRows <= 1) {
    throw new FlightError(
      `one row encodes to a ${String(largest)}-byte flight data message, over maxFlightDataBytes ${String(maxBytes)}`
    )
  }
  const middle = Math.ceil(batch.numRows / 2)
  yield* encodeBatch(compactDictionaries(batch.slice(0, middle)), maxBytes)
  yield* encodeBatch(compactDictionaries(batch.slice(middle)), maxBytes)
}

/** The id of the dictionary a message carries a chunk of, if it carries one. */
function dictionaryId({ dataHeader }: FlightData): number | undefined {
  const message = Message.decode(dataHeader)
  return message.isDictionaryBatch() ? message.header().id : undefined
}

/** Each dictionary id's chunks the server holds: the first one, and how many. */
type SentDictionaries = Map<number, { first: Data | undefined; chunks: number }>

/**
 * A batch's messages without the dictionary chunks already sent, which each
 * batch's own encoding repeats. A dictionary that starts with another chunk is
 * a new one and is sent whole; a longer one sends its new chunks as deltas.
 */
function* unsentMessages(
  { batch, messages }: EncodedBatch,
  sent: SentDictionaries
): Generator<FlightData> {
  const before = new Map(sent)
  const position = new Map<number, number>()
  for (const message of messages) {
    const id = dictionaryId(message)
    if (id === undefined) {
      yield message
      continue
    }
    const chunk = position.get(id) ?? 0
    position.set(id, chunk + 1)
    const first = batch.dictionaries.get(id)?.data[0] as Data | undefined
    const held = before.get(id)
    if (held?.first !== first || chunk >= (held?.chunks ?? 0)) {
      yield message
    }
    sent.set(id, { first, chunks: chunk + 1 })
  }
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
 * @returns FlightData message whose header and body are views of `ipcBytes`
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
 * @returns The header and body, as views of `ipcBytes`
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

  const header = ipcBytes.subarray(headerStart, headerEnd)
  const body = bodyStart < ipcBytes.length ? ipcBytes.subarray(bodyStart) : new Uint8Array()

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
 * @yields Each individual IPC message's bytes, as a view of `ipcBytes`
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
    const message = Message.decode(ipcBytes.subarray(headerStart, headerStart + metadataSize))
    const { bodyLength } = message
    const messageEnd = bodyStart + bodyLength

    yield ipcBytes.subarray(offset, messageEnd)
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
 * @param fallback - Returned for a stream that ends with no message
 * @returns The Arrow Schema, or `fallback` if the stream ends with no message
 * @throws {FlightDecodeError} When the first message is not a valid schema
 */
export async function getSchemaFromFlightData(
  stream: AsyncIterable<FlightData>,
  fallback?: Schema
): Promise<Schema | undefined> {
  for await (const { dataHeader, dataBody } of stream) {
    if (dataHeader.length === 0 && dataBody.length === 0) {
      continue
    }
    checkIpcHeader(dataHeader, dataBody)
    return decodeSchemaHeader(dataHeader)
  }

  return fallback
}

/**
 * Decode the IPC-encoded schema in a `FlightInfo.schema`,
 * `SchemaResult.schema`, prepared statement or `table_schema` column of
 * `getTables`.
 *
 * @param bytes - The encoded schema: one IPC message, with or without its length prefix
 * @returns The Arrow Schema
 * @throws {FlightDecodeError} When the bytes are not a valid schema message
 *
 * @example
 * ```ts
 * const info = await client.getFlightInfo(descriptor)
 * const schema = decodeIpcSchema(info.schema)
 * console.log(schema.fields.map((field) => field.name))
 * ```
 */
export function decodeIpcSchema(bytes: Uint8Array): Schema {
  const header = schemaHeader(bytes)
  if (header.length === 0) {
    throw new FlightDecodeError("schema has no bytes to decode")
  }
  checkIpcHeader(header, new Uint8Array())
  return decodeSchemaHeader(header)
}

/** Strips the length prefix of a schema message: 8 bytes, 4 before Arrow 0.15, or none. */
function schemaHeader(bytes: Uint8Array): Uint8Array {
  if (bytes.length < 8) {
    return bytes
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
  const first = view.getUint32(0, true)
  const [start, length] = first === 0xffffffff ? [8, view.getUint32(4, true)] : [4, first]
  // A bare flatbuffer starts with an offset to its root, which is never nearly its whole length
  return start + length <= bytes.length && (start === 8 || start + length > bytes.length - 8)
    ? bytes.subarray(start, start + length)
    : bytes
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
