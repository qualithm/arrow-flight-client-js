/**
 * Bounds checks on an Arrow IPC message header, run before apache-arrow decodes it. The decoder
 * trusts every length in the flatbuffer and allocates from it, so one corrupt length exhausts
 * memory instead of failing. This walk reads only what it can verify lies inside the bytes it was
 * given, and refuses row counts the body could not hold: the decoder takes those on trust too, and a
 * forged one yields a table that loops over rows that aren't there.
 */

import { FlightDecodeError } from "./errors.js"

/** `MessageHeader` union tags (Arrow `Message.fbs`). */
const HEADER_SCHEMA = 1
const HEADER_DICTIONARY_BATCH = 2
const HEADER_RECORD_BATCH = 3

/** `FieldNode` and `Buffer` are both two `long`s. */
const STRUCT_16 = 16
/** Each element of a vector of tables or strings is a 4-byte offset. */
const OFFSET = 4
/** Nesting deeper than any real schema means a corrupt or hostile header. */
const MAX_FIELD_DEPTH = 64

class HeaderBoundsError extends Error {}

/** A flatbuffer reader that refuses any read outside its bytes. */
class Reader {
  private readonly bytes: Uint8Array
  private readonly view: DataView

  constructor(bytes: Uint8Array) {
    this.bytes = bytes
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
  }

  private need(at: number, size: number): void {
    if (!Number.isSafeInteger(at) || at < 0 || at + size > this.bytes.byteLength) {
      throw new HeaderBoundsError()
    }
  }

  u8(at: number): number {
    this.need(at, 1)
    return this.view.getUint8(at)
  }

  u16(at: number): number {
    this.need(at, 2)
    return this.view.getUint16(at, true)
  }

  i16(at: number): number {
    this.need(at, 2)
    return this.view.getInt16(at, true)
  }

  i32(at: number): number {
    this.need(at, 4)
    return this.view.getInt32(at, true)
  }

  u32(at: number): number {
    this.need(at, 4)
    return this.view.getUint32(at, true)
  }

  i64(at: number): number {
    this.need(at, 8)
    const value = this.view.getBigInt64(at, true)
    if (value < 0n || value > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new HeaderBoundsError()
    }
    return Number(value)
  }

  /** The position of field `index` in the table at `table`, or undefined when absent. */
  field(table: number, index: number): number | undefined {
    this.need(table, 4)
    const vtable = table - this.view.getInt32(table, true)
    const vtableSize = this.u16(vtable)
    const slot = 4 + 2 * index
    if (slot + 2 > vtableSize) {
      return undefined
    }
    const offset = this.u16(vtable + slot)
    return offset === 0 ? undefined : table + offset
  }

  /** Follow the offset stored at `at` to the table, vector or string it points to. */
  deref(at: number): number {
    return at + this.u32(at)
  }

  /** Check the vector at `vector` fits its bytes; returns its element count. */
  vector(vector: number, elementSize: number): number {
    const count = this.u32(vector)
    this.need(vector + 4, count * elementSize)
    return count
  }
}

function checkFields(reader: Reader, vector: number, depth: number): void {
  if (depth > MAX_FIELD_DEPTH) {
    throw new HeaderBoundsError()
  }
  const count = reader.vector(vector, OFFSET)
  for (let index = 0; index < count; index++) {
    const field = reader.deref(vector + 4 + OFFSET * index)
    const name = reader.field(field, 0)
    if (name !== undefined) {
      reader.vector(reader.deref(name), 1)
    }
    const children = reader.field(field, 5)
    if (children !== undefined) {
      checkFields(reader, reader.deref(children), depth + 1)
    }
    const metadata = reader.field(field, 6)
    if (metadata !== undefined) {
      checkKeyValues(reader, reader.deref(metadata))
    }
  }
}

function checkKeyValues(reader: Reader, vector: number): void {
  const count = reader.vector(vector, OFFSET)
  for (let index = 0; index < count; index++) {
    const pair = reader.deref(vector + 4 + OFFSET * index)
    for (const slot of [0, 1]) {
      const text = reader.field(pair, slot)
      if (text !== undefined) {
        reader.vector(reader.deref(text), 1)
      }
    }
  }
}

/**
 * What one buffer of a field must hold for `n` rows: a validity bitmap, fixed-width values of
 * `bits` each, 32- or 64-bit offsets, or bytes whose size the header can't tell (`any`).
 */
type BufferKind = "validity" | "offsets32" | "offsets64" | "any" | { bits: number }

/** The buffers one field node owns, in IPC order; `undefined` for a layout this walk can't model. */
type NodeLayout = BufferKind[] | undefined

/**
 * The last schema a stream declared, flattened to its record batch nodes, depth first. Opaque to
 * callers: start each stream with `{}` and pass the same object for every message in it.
 */
export type IpcStreamState = {
  /** @hidden */
  nodes?: NodeLayout[]
  /** @hidden */
  topLevel?: Set<number>
}

/** `Type` union tags (Arrow `Schema.fbs`). */
const TypeTag = {
  Null: 1,
  Int: 2,
  FloatingPoint: 3,
  Binary: 4,
  Utf8: 5,
  Bool: 6,
  Decimal: 7,
  Date: 8,
  Time: 9,
  Timestamp: 10,
  Interval: 11,
  List: 12,
  Struct: 13,
  Union: 14,
  FixedSizeBinary: 15,
  FixedSizeList: 16,
  Map: 17,
  Duration: 18,
  LargeBinary: 19,
  LargeUtf8: 20,
  LargeList: 21,
  RunEndEncoded: 22
} as const

/** A scalar field of the table at `table`, or `fallback` when absent. */
function scalar(
  reader: Reader,
  table: number,
  index: number,
  read: "i16" | "i32",
  fallback: number
): number {
  const at = reader.field(table, index)
  return at === undefined ? fallback : reader[read](at)
}

function fixed(bits: number): NodeLayout {
  return bits > 0 ? ["validity", { bits }] : undefined
}

/** Reads a scalar field of a type table, or its default when absent. */
type TypeField = (index: number, read: "i16" | "i32", fallback: number) => number

const VALIDITY_ONLY: BufferKind[] = ["validity"]

/** Each modelled type's own buffers, not counting its children's. */
const TYPE_BUFFERS: Record<number, (at: TypeField) => NodeLayout> = {
  [TypeTag.Null]: () => [],
  [TypeTag.RunEndEncoded]: () => [],
  [TypeTag.Int]: (at) => fixed(at(0, "i32", 0)),
  [TypeTag.FloatingPoint]: (at) => fixed([16, 32, 64][at(0, "i16", 0)] ?? 0),
  [TypeTag.Binary]: () => ["validity", "offsets32", "any"],
  [TypeTag.Utf8]: () => ["validity", "offsets32", "any"],
  [TypeTag.LargeBinary]: () => ["validity", "offsets64", "any"],
  [TypeTag.LargeUtf8]: () => ["validity", "offsets64", "any"],
  [TypeTag.Bool]: () => fixed(1),
  [TypeTag.Decimal]: (at) => fixed(at(2, "i32", 128)),
  [TypeTag.Date]: (at) => fixed(at(0, "i16", 1) === 0 ? 32 : 64),
  [TypeTag.Time]: (at) => fixed(at(1, "i32", 32)),
  [TypeTag.Timestamp]: () => fixed(64),
  [TypeTag.Duration]: () => fixed(64),
  [TypeTag.Interval]: (at) => fixed([32, 64, 128][at(0, "i16", 0)] ?? 0),
  [TypeTag.FixedSizeBinary]: (at) => fixed(8 * at(0, "i32", 0)),
  [TypeTag.List]: () => ["validity", "offsets32"],
  [TypeTag.Map]: () => ["validity", "offsets32"],
  [TypeTag.LargeList]: () => ["validity", "offsets64"],
  [TypeTag.Struct]: () => VALIDITY_ONLY,
  [TypeTag.FixedSizeList]: () => VALIDITY_ONLY,
  [TypeTag.Union]: (at) => (at(0, "i16", 0) === 1 ? [{ bits: 8 }, { bits: 32 }] : [{ bits: 8 }])
}

/** The buffers a field of this type owns, not counting its children's. */
function typeBuffers(reader: Reader, tag: number, type: number | undefined): NodeLayout {
  const at: TypeField = (index, read, fallback) =>
    type === undefined ? fallback : scalar(reader, type, index, read, fallback)
  return Object.hasOwn(TYPE_BUFFERS, tag) ? TYPE_BUFFERS[tag](at) : undefined
}

/** Flatten the fields at `vector` into record batch node layouts, depth first. */
function layoutFields(
  reader: Reader,
  vector: number,
  nodes: NodeLayout[],
  topLevel?: Set<number>
): void {
  const count = reader.u32(vector)
  for (let index = 0; index < count; index++) {
    const field = reader.deref(vector + 4 + OFFSET * index)
    topLevel?.add(nodes.length)
    const dictionary = reader.field(field, 4)
    if (dictionary !== undefined) {
      // A dictionary-encoded field is one node of indices, whatever its value type.
      const indexType = reader.field(reader.deref(dictionary), 1)
      nodes.push(
        fixed(indexType === undefined ? 32 : scalar(reader, reader.deref(indexType), 0, "i32", 0))
      )
      continue
    }
    const tagAt = reader.field(field, 2)
    const typeAt = reader.field(field, 3)
    nodes.push(
      typeBuffers(
        reader,
        tagAt === undefined ? 0 : reader.u8(tagAt),
        typeAt === undefined ? undefined : reader.deref(typeAt)
      )
    )
    const children = reader.field(field, 5)
    if (children !== undefined) {
      layoutFields(reader, reader.deref(children), nodes)
    }
  }
}

/** The fewest bytes a buffer of this kind needs for `rows` rows, with `nulls` of them null. */
function bytesNeeded(kind: BufferKind, rows: number, nulls: number, length: number): number {
  if (kind === "any") {
    return 0
  }
  if (kind === "validity") {
    return nulls === 0 && length === 0 ? 0 : Math.ceil(rows / 8)
  }
  if (kind === "offsets32" || kind === "offsets64") {
    return rows === 0 ? 0 : (kind === "offsets32" ? 4 : 8) * (rows + 1)
  }
  return Math.ceil((rows * kind.bits) / 8)
}

type Node = { length: number; nulls: number }

/** The batch's field nodes, refusing one with more rows than `maxRows` or more nulls than rows. */
function readNodes(reader: Reader, batch: number, maxRows: number): Node[] {
  const nodesAt = reader.field(batch, 1)
  if (nodesAt === undefined) {
    return []
  }
  const vector = reader.deref(nodesAt)
  const count = reader.vector(vector, STRUCT_16)
  const nodes: Node[] = []
  for (let index = 0; index < count; index++) {
    const region = vector + 4 + STRUCT_16 * index
    const length = reader.i64(region)
    const nulls = reader.i64(region + 8)
    if (length > maxRows || nulls > length) {
      throw new HeaderBoundsError()
    }
    nodes.push({ length, nulls })
  }
  return nodes
}

/** The batch's buffer lengths, refusing one that ends past the body. */
function readBuffers(reader: Reader, batch: number, bodyLength: number): number[] {
  const buffersAt = reader.field(batch, 2)
  if (buffersAt === undefined) {
    return []
  }
  const vector = reader.deref(buffersAt)
  const count = reader.vector(vector, STRUCT_16)
  const buffers: number[] = []
  for (let index = 0; index < count; index++) {
    const region = vector + 4 + STRUCT_16 * index
    const length = reader.i64(region + 8)
    if (reader.i64(region) + length > bodyLength) {
      throw new HeaderBoundsError()
    }
    buffers.push(length)
  }
  return buffers
}

/**
 * Refuse a buffer too short for its node's rows, and a batch whose nodes or buffers don't match the
 * schema's layout: the decoder reads them in order and ignores any left over, so a mismatch would
 * otherwise pair buffers with the wrong rows. Past the first field this walk can't model, the order
 * is unknown, so only the fields before it are checked.
 */
function checkBufferSizes(layout: NodeLayout[], nodes: Node[], buffers: number[]): void {
  let buffer = 0
  for (const [index, kinds] of layout.entries()) {
    if (kinds === undefined) {
      return
    }
    const node = nodes.at(index)
    if (node === undefined) {
      throw new HeaderBoundsError()
    }
    for (const kind of kinds) {
      const length = buffers.at(buffer)
      if (length === undefined || length < bytesNeeded(kind, node.length, node.nulls, length)) {
        throw new HeaderBoundsError()
      }
      buffer++
    }
  }
  if (nodes.length !== layout.length || buffers.length !== buffer) {
    throw new HeaderBoundsError()
  }
}

/**
 * The most rows a batch may declare when no buffer backs them: a compressed body, or columns that
 * own no buffers (null and run-end encoded). Far above any real Flight batch, far below a count
 * that would stall the decoder's callers.
 */
const MAX_UNBACKED_ROWS = 2 ** 24

/** Metadata version V5, the first whose buffer layout this walk models (Union lost its bitmap). */
const METADATA_V5 = 4

/** Whether no buffer backs the batch's rows: its body is compressed, or no top-level column owns one. */
function isUnbacked(compressed: boolean, schema: IpcStreamState | undefined): boolean {
  const layout = schema?.nodes
  if (compressed) {
    return true
  }
  return (
    layout !== undefined &&
    [...(schema?.topLevel ?? [])].every((index) => layout[index]?.length === 0)
  )
}

/**
 * Check every row count in a record batch against the body: no node may claim more rows than the
 * body has bits, nor more nulls than rows, and a top-level node no more rows than the batch. With
 * the stream's schema, each buffer must also be long enough for its node's rows. A compressed batch,
 * or one whose top-level columns own no buffers, is held to `MAX_UNBACKED_ROWS` instead of the bits.
 */
function checkRecordBatch(
  reader: Reader,
  batch: number,
  bodyLength: number,
  schema?: IpcStreamState & { version: number }
): void {
  const compressed = reader.field(batch, 3) !== undefined
  const layout = schema?.nodes
  const maxRows = isUnbacked(compressed, schema) ? MAX_UNBACKED_ROWS : bodyLength * 8
  const lengthAt = reader.field(batch, 0)
  const rows = lengthAt === undefined ? 0 : reader.i64(lengthAt)
  if (rows > maxRows) {
    throw new HeaderBoundsError()
  }
  const nodes = readNodes(reader, batch, maxRows)
  // The first node is always a top-level field's, whatever the schema.
  const topLevel = schema?.topLevel ?? new Set(nodes.length > 0 ? [0] : [])
  for (const index of topLevel) {
    if ((nodes[index]?.length ?? 0) > rows) {
      throw new HeaderBoundsError()
    }
  }
  const buffers = readBuffers(reader, batch, bodyLength)
  // Compressed buffers hold fewer bytes than their rows need: only the row caps apply to them.
  if (layout !== undefined && !compressed && (schema?.version ?? 0) >= METADATA_V5) {
    checkBufferSizes(layout, nodes, buffers)
  }
}

/**
 * Whether a header is itself the IPC end-of-stream marker.
 *
 * @internal Not part of the package's public API
 */
export function isEndOfStream(header: Uint8Array): boolean {
  if (header.byteLength !== 8) {
    return false
  }
  const view = new DataView(header.buffer, header.byteOffset, header.byteLength)
  return view.getUint32(0, true) === 0xffffffff && view.getInt32(4, true) === 0
}

/**
 * Refuse a body that is not exactly the header's `bodyLength`. Arrow counts body padding in
 * `bodyLength`, so a conforming writer never sends trailing bytes. Any extra bytes would be framed
 * and decoded as further IPC messages that this walk never saw.
 */
function checkBodyLength(bodyLength: number, body: Uint8Array): void {
  if (body.byteLength !== bodyLength) {
    throw new HeaderBoundsError()
  }
}

/**
 * Check the lengths in the `MessageHeader` union member at `table` against the body, recording a
 * schema's node layout in `stream` for the record batches after it.
 */
function checkMessageHeader(
  reader: Reader,
  { type, table, version }: { type: number; table: number; version: number },
  bodyLength: number,
  stream: IpcStreamState | undefined
): void {
  if (type === HEADER_RECORD_BATCH) {
    checkRecordBatch(reader, table, bodyLength, stream && { ...stream, version })
  } else if (type === HEADER_DICTIONARY_BATCH) {
    const data = reader.field(table, 1)
    if (data !== undefined) {
      checkRecordBatch(reader, reader.deref(data), bodyLength)
    }
  } else if (type === HEADER_SCHEMA) {
    const fields = reader.field(table, 1)
    if (fields !== undefined) {
      checkFields(reader, reader.deref(fields), 0)
    }
    if (stream !== undefined) {
      const nodes: NodeLayout[] = []
      const topLevel = new Set<number>()
      if (fields !== undefined) {
        layoutFields(reader, reader.deref(fields), nodes, topLevel)
      }
      stream.nodes = nodes
      stream.topLevel = topLevel
    }
    const metadata = reader.field(table, 2)
    if (metadata !== undefined) {
      checkKeyValues(reader, reader.deref(metadata))
    }
  }
}

/**
 * Refuse an IPC message header whose lengths don't fit the bytes that arrived with it, whose body
 * is not exactly the length the header declares, or whose row counts the body could not hold.
 *
 * @param header - the FlightData's `dataHeader`: one flatbuffer-encoded `Message`
 * @param body - the FlightData's `dataBody`
 * @param stream - the state of the stream the message is in: a schema message records its layout
 *   here, and later record batches are checked against it. Omit it to check the message alone.
 * @returns The header's `bodyLength`, which the checks guarantee is `body.byteLength`
 * @throws {FlightDecodeError} When any length in the header points outside the header or body, the
 *   body is longer or shorter than the header's `bodyLength`, a node claims more rows than the body
 *   has bits or than its batch, more nulls than rows, or (with a schema) a buffer is too short for
 *   its rows
 */
export function checkIpcHeader(
  header: Uint8Array,
  body: Uint8Array,
  stream?: IpcStreamState
): number {
  try {
    if (isEndOfStream(header)) {
      checkBodyLength(0, body)
      return 0
    }
    const reader = new Reader(header)
    const message = reader.deref(0)
    const bodyAt = reader.field(message, 3)
    const bodyLength = bodyAt === undefined ? 0 : reader.i64(bodyAt)
    checkBodyLength(bodyLength, body)
    const typeAt = reader.field(message, 1)
    const headerAt = reader.field(message, 2)
    if (typeAt !== undefined && headerAt !== undefined) {
      const version = scalar(reader, message, 0, "i16", 0)
      checkMessageHeader(
        reader,
        { type: reader.u8(typeAt), table: reader.deref(headerAt), version },
        bodyLength,
        stream
      )
    }
    const metadata = reader.field(message, 4)
    if (metadata !== undefined) {
      checkKeyValues(reader, reader.deref(metadata))
    }
    return bodyLength
  } catch (error) {
    // Every read is bounds-checked, so a bounds failure is the only thing that can land here.
    throw new FlightDecodeError("flight data header has a length outside its bytes", error)
  }
}
