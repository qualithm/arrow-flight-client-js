import {
  Binary,
  Bool,
  type Data,
  type DataType,
  DateDay,
  DateMillisecond,
  Dictionary,
  Duration,
  Field,
  FixedSizeBinary,
  FixedSizeList,
  Float32,
  Float64,
  Int32,
  Int64,
  IntervalDayTime,
  LargeUtf8,
  List,
  makeData,
  Null,
  RecordBatch,
  Schema,
  Struct,
  Table,
  TimeMillisecond,
  TimestampMillisecond,
  TimeUnit,
  Utf8,
  type Vector,
  vectorFromArray
} from "apache-arrow"
import { describe, expect, it } from "vitest"

import { FlightDecodeError } from "../../../client/errors.js"
import { decodeFlightDataStream, encodeTableToFlightData } from "../../../client/ipc.js"
import { checkIpcHeader, type IpcStreamState } from "../../../client/ipc-bounds.js"
import type { FlightData } from "../../../gen/arrow/flight/Flight_pb.js"

/** What the bounds walk throws, as opposed to apache-arrow failing on what it let through. */
const BOUNDS_MESSAGE = "flight data header has a length outside its bytes"

async function messagesOf(table: Table): Promise<FlightData[]> {
  const messages: FlightData[] = []
  for await (const message of encodeTableToFlightData(table)) {
    messages.push(message)
  }
  return messages
}

/** Frame one IPC message as the stream format lays it out: marker, size, padded header, body. */
function frame(header: Uint8Array, body: Uint8Array): Uint8Array {
  const padded = Math.ceil(header.byteLength / 8) * 8
  const bytes = new Uint8Array(8 + padded + body.byteLength)
  const view = new DataView(bytes.buffer)
  view.setUint32(0, 0xffffffff, true)
  view.setInt32(4, header.byteLength, true)
  bytes.set(header, 8)
  bytes.set(body, 8 + padded)
  return bytes
}

function concat(...parts: Uint8Array[]): Uint8Array {
  const bytes = new Uint8Array(parts.reduce((sum, part) => sum + part.byteLength, 0))
  let offset = 0
  for (const part of parts) {
    bytes.set(part, offset)
    offset += part.byteLength
  }
  return bytes
}

/** The byte offset of the nodes vector's element count in a record batch message header. */
function nodesCountAt(header: Uint8Array): number {
  const view = new DataView(header.buffer, header.byteOffset, header.byteLength)
  const deref = (at: number): number => at + view.getUint32(at, true)
  const field = (table: number, index: number): number => {
    const vtable = table - view.getInt32(table, true)
    return table + view.getUint16(vtable + 4 + 2 * index, true)
  }
  const batch = deref(field(deref(0), 2))
  return deref(field(batch, 1))
}

/**
 * Rewrite a record batch header's row counts in place: the batch's `length`, and a field node's
 * `length` and `null_count`.
 */
function patchRows(
  header: Uint8Array,
  patch: { rows?: bigint; node?: number; length?: bigint; nulls?: bigint }
): void {
  const view = new DataView(header.buffer, header.byteOffset, header.byteLength)
  const deref = (at: number): number => at + view.getUint32(at, true)
  const field = (table: number, index: number): number => {
    const vtable = table - view.getInt32(table, true)
    const offset = view.getUint16(vtable + 4 + 2 * index, true)
    expect(offset).not.toBe(0)
    return table + offset
  }
  const batch = deref(field(deref(0), 2))
  if (patch.rows !== undefined) {
    view.setBigInt64(field(batch, 0), patch.rows, true)
  }
  const node = deref(field(batch, 1)) + 4 + 16 * (patch.node ?? 0)
  if (patch.length !== undefined) {
    view.setBigInt64(node, patch.length, true)
  }
  if (patch.nulls !== undefined) {
    view.setBigInt64(node + 8, patch.nulls, true)
  }
}

/** A table's messages with its record batch header patched. */
async function patched(
  table: Table,
  patch: Parameters<typeof patchRows>[1]
): Promise<FlightData[]> {
  const messages = await messagesOf(table)
  const batch = messages[messages.length - 1]
  const header = batch.dataHeader.slice()
  patchRows(header, patch)
  return [...messages.slice(0, -1), { ...batch, dataHeader: header }]
}

async function* streamOf(messages: readonly FlightData[]): AsyncGenerator<FlightData> {
  for (const message of messages) {
    await Promise.resolve()
    yield message
  }
}

/** Drain a decode, returning what it yielded and what it threw. */
async function decodeAll(
  messages: readonly FlightData[]
): Promise<{ batches: RecordBatch[]; error: unknown }> {
  const batches: RecordBatch[] = []
  try {
    for await (const batch of decodeFlightDataStream(streamOf(messages))) {
      batches.push(batch)
    }
  } catch (error) {
    return { batches, error }
  }
  return { batches, error: undefined }
}

/** A schema and one record batch whose body carries a second, framed record batch message. */
async function withSmuggledMessage(
  forge: (header: Uint8Array) => void = () => undefined
): Promise<FlightData[]> {
  const [schema, batch] = await messagesOf(
    new Table({ id: vectorFromArray([1, 2, 3], new Int32()) })
  )
  const [, injected] = await messagesOf(
    new Table({ id: vectorFromArray([7, 8, 9, 10], new Int32()) })
  )
  const header = injected.dataHeader.slice()
  forge(header)
  return [schema, { ...batch, dataBody: concat(batch.dataBody, frame(header, injected.dataBody)) }]
}

/** A one-column table whose column is `depth` structs deep around an Int32. */
function nested(depth: number): Table {
  let type: DataType = new Int32()
  let data: Data = makeData({ type: new Int32(), length: 1, data: Int32Array.of(1) })
  for (let level = 0; level < depth; level++) {
    const struct = new Struct([new Field(`l${String(level)}`, type)])
    data = makeData({ type: struct, length: 1, nullCount: 0, children: [data] })
    type = struct
  }
  const schema = new Schema([new Field("root", type)])
  return new Table(
    schema,
    new RecordBatch(
      schema,
      makeData({ type: new Struct(schema.fields), length: 1, nullCount: 0, children: [data] })
    )
  )
}

describe("checkIpcHeader", () => {
  it("accepts every message of a valid stream with schema and field metadata", async () => {
    const id = vectorFromArray([1, 2], new Int32())
    const field = new Field("id", new Int32(), false, new Map([["unit", "count"]]))
    const schema = new Schema([field], new Map([["source", "test"]]))
    const table = new Table(
      schema,
      new RecordBatch(
        schema,
        makeData({
          type: new Struct(schema.fields),
          length: 2,
          nullCount: 0,
          children: [id.data[0]]
        })
      )
    )
    for (const message of await messagesOf(table)) {
      expect(() => {
        checkIpcHeader(message.dataHeader, message.dataBody)
      }).not.toThrow()
    }
  })

  it("accepts a schema nested a few levels deep", async () => {
    const [schemaMessage] = await messagesOf(nested(3))
    expect(() => {
      checkIpcHeader(schemaMessage.dataHeader, schemaMessage.dataBody)
    }).not.toThrow()
  })

  it("refuses a schema nested deeper than any real one", async () => {
    const [schemaMessage] = await messagesOf(nested(70))
    expect(() => {
      checkIpcHeader(schemaMessage.dataHeader, schemaMessage.dataBody)
    }).toThrow(FlightDecodeError)
  })

  it("refuses a record batch whose body is shorter than its header claims", async () => {
    const messages = await messagesOf(new Table({ id: vectorFromArray([1, 2, 3], new Int32()) }))
    const batch = messages[messages.length - 1]
    expect(() => {
      checkIpcHeader(batch.dataHeader, batch.dataBody.slice(0, 1))
    }).toThrow(FlightDecodeError)
  })

  it("refuses a record batch whose body is one byte longer than its 8-aligned body length", async () => {
    const messages = await messagesOf(new Table({ id: vectorFromArray([1, 2, 3], new Int32()) }))
    const batch = messages[messages.length - 1]
    expect(batch.dataBody.byteLength % 8).toBe(0)
    expect(() => {
      checkIpcHeader(batch.dataHeader, concat(batch.dataBody, Uint8Array.of(0)))
    }).toThrow(FlightDecodeError)
  })

  it("refuses a body on a message whose header declares none", async () => {
    const [schemaMessage] = await messagesOf(nested(1))
    expect(schemaMessage.dataBody.byteLength).toBe(0)
    expect(() => {
      checkIpcHeader(schemaMessage.dataHeader, new Uint8Array(8))
    }).toThrow(FlightDecodeError)
  })

  it("refuses a body on the end-of-stream marker", () => {
    expect(() => {
      checkIpcHeader(Uint8Array.of(0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0), new Uint8Array(8))
    }).toThrow(FlightDecodeError)
  })

  it("lets the end-of-stream marker through as a header", () => {
    expect(() => {
      checkIpcHeader(Uint8Array.of(0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0), new Uint8Array())
    }).not.toThrow()
  })
})

describe("checkIpcHeader row counts", () => {
  // The bounds walk's refusal, not apache-arrow failing on the bytes after it let them through.
  const BOUNDS = expect.objectContaining({
    name: "FlightDecodeError",
    message: BOUNDS_MESSAGE
  })
  const oneRow = (): Table => new Table({ id: vectorFromArray([1], new Int32()) })
  const last = (messages: FlightData[]): FlightData => messages[messages.length - 1]

  it("refuses a one-row batch whose row counts are patched to 2^40, before decoding", async () => {
    const messages = await patched(oneRow(), { rows: 2n ** 40n, length: 2n ** 40n })
    const started = performance.now()
    const { batches, error } = await decodeAll(messages)
    expect(performance.now() - started).toBeLessThan(1000)
    expect(error).toEqual(BOUNDS)
    expect(batches).toHaveLength(0)
  }, 5000)

  it("refuses more rows than the body has bits, without a schema", async () => {
    const batch = last(await messagesOf(oneRow()))
    const header = batch.dataHeader.slice()
    patchRows(header, { rows: BigInt(batch.dataBody.byteLength * 8 + 1) })
    expect(() => checkIpcHeader(header, batch.dataBody)).toThrow(FlightDecodeError)
  })

  it("refuses a node with more nulls than rows", async () => {
    const batch = last(await patched(oneRow(), { nulls: 2n }))
    expect(() => checkIpcHeader(batch.dataHeader, batch.dataBody)).toThrow(FlightDecodeError)
  })

  it("refuses a top-level node with more rows than its batch", async () => {
    const batch = last(await patched(oneRow(), { length: 2n }))
    expect(() => checkIpcHeader(batch.dataHeader, batch.dataBody)).toThrow(FlightDecodeError)
  })

  it("refuses a fixed-width buffer too short for its rows once the schema is known", async () => {
    const messages = await patched(oneRow(), { rows: 10n, length: 10n })
    const batch = last(messages)
    // Ten rows fit the body's bits, so only the Int32 width shows the data buffer is short.
    expect(() => checkIpcHeader(batch.dataHeader, batch.dataBody)).not.toThrow()
    const { error } = await decodeAll(messages)
    expect(error).toEqual(BOUNDS)
  })

  it("refuses Utf8 offsets too short for their rows", async () => {
    const table = new Table({ name: vectorFromArray(["a", "b"], new Utf8()) })
    const { error } = await decodeAll(await patched(table, { rows: 9n, length: 9n }))
    expect(error).toEqual(BOUNDS)
  })

  it("refuses a validity bitmap too short for its rows", async () => {
    const values = Array.from({ length: 8 }, (_, index) => (index === 3 ? null : index))
    const table = new Table({ id: vectorFromArray(values, new Int32()) })
    const messages = await patched(table, { rows: 9n, length: 9n })
    const { error } = await decodeAll(messages)
    expect(error).toEqual(BOUNDS)
  })

  it("decodes a column of each type it models, and refuses each one's rows overstated", async () => {
    const columns: Record<string, Vector> = {
      float: vectorFromArray([1.5, 2.5], new Float64()),
      half: vectorFromArray([1, 2], new Float32()),
      flag: vectorFromArray([true, false], new Bool()),
      day: vectorFromArray([new Date(0), new Date(86_400_000)], new DateDay()),
      millis: vectorFromArray([new Date(0), new Date(1)], new DateMillisecond()),
      time: vectorFromArray([1, 2], new TimeMillisecond()),
      stamp: vectorFromArray([1, 2], new TimestampMillisecond()),
      span: vectorFromArray([1n, 2n], new Duration(TimeUnit.SECOND)),
      interval: vectorFromArray([Int32Array.of(1, 2), Int32Array.of(3, 4)], new IntervalDayTime()),
      big: vectorFromArray([1n, 2n], new Int64()),
      text: vectorFromArray(["a", "bc"], new Utf8()),
      bytes: vectorFromArray([Uint8Array.of(1), Uint8Array.of(2, 3)], new Binary()),
      large: vectorFromArray(["a", "bc"], new LargeUtf8()),
      fixed: vectorFromArray([Uint8Array.of(1, 2), Uint8Array.of(3, 4)], new FixedSizeBinary(2)),
      pair: vectorFromArray(
        [
          [1, 2],
          [3, 4]
        ],
        new FixedSizeList(2, new Field("item", new Int32()))
      ),
      record: vectorFromArray([{ a: 1 }, { a: 2 }], new Struct([new Field("a", new Int32())])),
      nothing: vectorFromArray([null, null], new Null())
    }
    // A batch of only null columns has an empty body: its rows are held to a fixed ceiling, not
    // the body's bits.
    const nulls = new Table({ nothing: columns.nothing })
    expect((await decodeAll(await messagesOf(nulls))).error).toBeUndefined()
    const huge = await patched(nulls, { rows: 2n ** 40n, length: 2n ** 40n, nulls: 2n ** 40n })
    expect((await decodeAll(huge)).error).toEqual(BOUNDS)
    for (const [name, vector] of Object.entries(columns)) {
      const table = new Table(
        name === "nothing" ? { nothing: vector, float: columns.float } : { [name]: vector }
      )
      const { batches, error } = await decodeAll(await messagesOf(table))
      expect(error, name).toBeUndefined()
      expect(batches[0]?.numRows, name).toBe(2)
      // Every row of a bool or null column fits a body this size, so the bit cap is its check. A
      // nested column's rows live in its children, whose counts only the bit cap bounds.
      if (!["nothing", "flag", "pair", "record"].includes(name)) {
        const body = last(await messagesOf(table)).dataBody.byteLength
        const rows = BigInt(body * 8)
        const { error: overstated } = await decodeAll(await patched(table, { rows, length: rows }))
        expect(overstated, name).toEqual(BOUNDS)
      }
    }
  })

  it("refuses a batch with fewer or more nodes than its schema declares", async () => {
    const two = await messagesOf(
      new Table({ a: vectorFromArray([1], new Int32()), b: vectorFromArray([2], new Int32()) })
    )
    const one = await messagesOf(oneRow())
    const twoSchema: IpcStreamState = {}
    checkIpcHeader(two[0].dataHeader, two[0].dataBody, twoSchema)
    const oneSchema: IpcStreamState = {}
    checkIpcHeader(one[0].dataHeader, one[0].dataBody, oneSchema)
    const oneBatch = last(one)
    const twoBatch = last(two)
    expect(() => checkIpcHeader(oneBatch.dataHeader, oneBatch.dataBody, twoSchema)).toThrow(
      FlightDecodeError
    )
    expect(() => checkIpcHeader(twoBatch.dataHeader, twoBatch.dataBody, oneSchema)).toThrow(
      FlightDecodeError
    )
    expect(() => checkIpcHeader(twoBatch.dataHeader, twoBatch.dataBody, twoSchema)).not.toThrow()
  })

  it("still decodes nested, nullable and dictionary columns", async () => {
    const table = new Table({
      id: vectorFromArray([1, null, 3], new Int32()),
      name: vectorFromArray(["a", null, "c"]),
      tag: vectorFromArray(["x", "y", "x"], new Dictionary(new Utf8(), new Int32())),
      list: vectorFromArray([[1], [], [2, 3]], new List(new Field("item", new Int32())))
    })
    const { batches, error } = await decodeAll(await messagesOf(table))
    expect(error).toBeUndefined()
    expect(batches[0]?.numRows).toBe(3)
    const { batches: deep, error: deepError } = await decodeAll(await messagesOf(nested(3)))
    expect(deepError).toBeUndefined()
    expect(deep[0]?.numRows).toBe(1)
  })
})

describe("checkIpcHeader with one length forged", () => {
  /** Reads a flatbuffer's tables: what an offset points to, and where a table holds a field. */
  function flatbuffer(header: Uint8Array): {
    deref: (at: number) => number
    field: (table: number, index: number) => number
    /** The union member the message carries. */
    member: number
  } {
    const view = new DataView(header.buffer, header.byteOffset, header.byteLength)
    const deref = (at: number): number => at + view.getUint32(at, true)
    const field = (table: number, index: number): number => {
      const vtable = table - view.getInt32(table, true)
      const offset = view.getUint16(vtable + 4 + 2 * index, true)
      expect(offset).not.toBe(0)
      return table + offset
    }
    return { deref, field, member: deref(field(deref(0), 2)) }
  }

  type Flatbuffer = ReturnType<typeof flatbuffer>
  /** Where a header holds the length to forge. */
  type Locate = (fb: Flatbuffer) => number

  /** A schema with metadata on itself and its fields, then a dictionary and a record batch. */
  async function tagged(): Promise<FlightData[]> {
    const tags = vectorFromArray(["x", "y", "x"], new Dictionary(new Utf8(), new Int32()))
    const lists = vectorFromArray([[1], [], [2]], new List(new Field("item", new Int32())))
    const fields = [
      new Field("tag", tags.type, true, new Map([["unit", "colour"]])),
      new Field("list", lists.type, true)
    ]
    const schema = new Schema(fields, new Map([["source", "test"]]))
    const children = [tags.data[0], lists.data[0]] as Data[]
    const type = new Struct(fields)
    const data = makeData({ type, length: 3, nullCount: 0, children })
    const messages = await messagesOf(new Table(schema, new RecordBatch(schema, data)))
    expect(messages).toHaveLength(3)
    return messages
  }

  const column = ({ deref, field, member }: Flatbuffer, index: number): number =>
    deref(deref(field(member, 1)) + 4 + 4 * index)
  const pair = ({ deref }: Flatbuffer, metadata: number): number => deref(metadata + 4)
  const fieldMetadata = (fb: Flatbuffer): number => fb.deref(fb.field(column(fb, 0), 6))
  const schemaMetadata = (fb: Flatbuffer): number => fb.deref(fb.field(fb.member, 2))
  const text = (fb: Flatbuffer, metadata: number, slot: number): number =>
    fb.deref(fb.field(pair(fb, metadata), slot))
  /** The record batch itself, or the one a dictionary batch holds. */
  const inBatch =
    (dictionary: boolean, locate: (fb: Flatbuffer, batch: number) => number): Locate =>
    (fb) =>
      locate(fb, dictionary ? fb.deref(fb.field(fb.member, 1)) : fb.member)
  const nodes = (fb: Flatbuffer, batch: number): number => fb.deref(fb.field(batch, 1))
  const buffers = (fb: Flatbuffer, batch: number): number => fb.deref(fb.field(batch, 2))

  const COUNT = 0xffffffff
  const pastBody = 2n ** 40n

  const cases: [name: string, message: number, locate: Locate, value: number | bigint][] = [
    ["the header table's offset", 0, ({ deref, field }) => field(deref(0), 2), COUNT],
    ["a schema's field count", 0, ({ deref, field, member }) => deref(field(member, 1)), COUNT],
    ["a field name's length", 0, (fb) => fb.deref(fb.field(column(fb, 0), 0)), COUNT],
    ["a field's child count", 0, (fb) => fb.deref(fb.field(column(fb, 1), 5)), COUNT],
    ["a field's metadata count", 0, fieldMetadata, COUNT],
    ["a field metadata key's length", 0, (fb) => text(fb, fieldMetadata(fb), 0), COUNT],
    ["a field metadata value's length", 0, (fb) => text(fb, fieldMetadata(fb), 1), COUNT],
    ["a schema's metadata count", 0, schemaMetadata, COUNT],
    ["a schema metadata key's length", 0, (fb) => text(fb, schemaMetadata(fb), 0), COUNT],
    ["a schema metadata value's length", 0, (fb) => text(fb, schemaMetadata(fb), 1), COUNT],
    ...[true, false].flatMap((dictionary): typeof cases => {
      const kind = dictionary ? "a dictionary batch's" : "a record batch's"
      const at = dictionary ? 1 : 2
      const locate = (find: (fb: Flatbuffer, batch: number) => number): Locate =>
        inBatch(dictionary, find)
      return [
        [`${kind} body length`, at, ({ deref, field }) => field(deref(0), 3), pastBody],
        [`${kind} row count`, at, locate((fb, batch) => fb.field(batch, 0)), pastBody],
        [`${kind} node count`, at, locate(nodes), COUNT],
        [`${kind} node length`, at, locate((fb, batch) => nodes(fb, batch) + 4), pastBody],
        [`${kind} null count`, at, locate((fb, batch) => nodes(fb, batch) + 12), pastBody],
        [`${kind} buffer count`, at, locate(buffers), COUNT],
        [`${kind} buffer offset`, at, locate((fb, batch) => buffers(fb, batch) + 4), pastBody],
        [`${kind} negative buffer offset`, at, locate((fb, batch) => buffers(fb, batch) + 4), -8n],
        [`${kind} buffer length`, at, locate((fb, batch) => buffers(fb, batch) + 12), pastBody],
        [`${kind} negative buffer length`, at, locate((fb, batch) => buffers(fb, batch) + 12), -8n]
      ]
    })
  ]

  it("accepts the message each case forges", async () => {
    const { batches, error } = await decodeAll(await tagged())
    expect(error).toBeUndefined()
    expect(batches[0]?.numRows).toBe(3)
  })

  it.each(cases)("refuses %s, before decoding it", async (_, at, locate, value) => {
    const messages = await tagged()
    const dataHeader = messages[at].dataHeader.slice()
    const view = new DataView(dataHeader.buffer)
    if (typeof value === "bigint") {
      view.setBigInt64(locate(flatbuffer(dataHeader)), value, true)
    } else {
      view.setUint32(locate(flatbuffer(dataHeader)), value, true)
    }
    messages[at] = { ...messages[at], dataHeader }

    expect(() => checkIpcHeader(dataHeader, messages[at].dataBody)).toThrow(BOUNDS_MESSAGE)
    const { batches, error } = await decodeAll(messages)
    expect(error).toBeInstanceOf(FlightDecodeError)
    expect((error as Error).message).toBe(BOUNDS_MESSAGE)
    expect(batches).toHaveLength(0)
  })

  /** A message with only `custom_metadata`, which apache-arrow never writes: one pair, "k" = "v". */
  function customMetadata(): { header: Uint8Array; view: DataView; lengths: number[] } {
    const header = new Uint8Array(72)
    const view = new DataView(header.buffer)
    view.setUint32(0, 20, true) // the message table
    view.setUint16(4, 14, true) // its vtable: size, table size, then field 4 at offset 4
    view.setUint16(6, 8, true)
    view.setUint16(16, 4, true)
    view.setInt32(20, 16, true)
    view.setUint32(24, 4, true) // the vector of pairs
    view.setUint32(28, 1, true)
    view.setUint32(32, 12, true) // the pair's table
    view.setUint16(36, 8, true) // its vtable: size, table size, key at 4, value at 8
    view.setUint16(38, 12, true)
    view.setUint16(40, 4, true)
    view.setUint16(42, 8, true)
    view.setInt32(44, 8, true)
    view.setUint32(48, 8, true) // the key's string
    view.setUint32(52, 12, true) // the value's string
    view.setUint32(56, 1, true)
    header[60] = 0x6b
    view.setUint32(64, 1, true)
    header[68] = 0x76
    return { header, view, lengths: [28, 56, 64] }
  }

  it("refuses a message's own metadata count, key length and value length", () => {
    const { header, view, lengths } = customMetadata()
    expect(() => checkIpcHeader(header, new Uint8Array())).not.toThrow()
    for (const at of lengths) {
      expect(view.getUint32(at, true)).toBe(1)
      view.setUint32(at, COUNT, true)
      expect(() => checkIpcHeader(header, new Uint8Array()), String(at)).toThrow(BOUNDS_MESSAGE)
      view.setUint32(at, 1, true)
    }
  })
})

describe("checkIpcHeader with rows, nodes and buffers that disagree", () => {
  const ints = (...values: (number | null)[]): Vector => vectorFromArray(values, new Int32())

  /** The state a stream of `table` has once its schema is read, and the stream's batch. */
  async function opened(table: Table): Promise<{ state: IpcStreamState; batch: FlightData }> {
    const [schema, batch] = await messagesOf(table)
    const state: IpcStreamState = {}
    checkIpcHeader(schema.dataHeader, schema.dataBody, state)
    return { state, batch }
  }

  /** `header` with the length of its batch's buffer `index` rewritten. */
  function withBufferLength(header: Uint8Array, index: number, length: number): Uint8Array {
    const forged = header.slice()
    const view = new DataView(forged.buffer)
    // The buffers field follows the nodes field in the batch's table
    const deref = (at: number): number => at + view.getUint32(at, true)
    const field = (table: number, slot: number): number =>
      table + view.getUint16(table - view.getInt32(table, true) + 4 + 2 * slot, true)
    const buffers = deref(field(deref(field(deref(0), 2)), 2))
    view.setBigInt64(buffers + 4 + 16 * index + 8, BigInt(length), true)
    return forged
  }

  it("refuses a validity bitmap with too few bits, whether or not the column has nulls", async () => {
    for (const [column, enough] of [
      [ints(1, null, 3, 4, 5, 6, 7, 8), 1],
      [ints(1, null, 3, 4, 5, 6, 7, 8, 9), 2],
      [ints(1, 2, 3, 4, 5, 6, 7, 8, 9), 2]
    ] as const) {
      const { state, batch } = await opened(new Table({ id: column }))
      const check = (length: number) => () =>
        checkIpcHeader(withBufferLength(batch.dataHeader, 0, length), batch.dataBody, state)
      expect(check(enough)).not.toThrow()
      expect(check(enough - 1), String(column.nullCount)).toThrow(BOUNDS_MESSAGE)
    }
  })

  // The bytes two rows of each type need in the buffer after the validity bitmap
  const widths: [name: string, column: Vector, bytes: number][] = [
    ["Float64", vectorFromArray([1.5, 2.5], new Float64()), 16],
    ["Float32", vectorFromArray([1, 2], new Float32()), 8],
    ["Bool", vectorFromArray([true, false], new Bool()), 1],
    ["DateDay", vectorFromArray([new Date(0), new Date(0)], new DateDay()), 8],
    ["DateMillisecond", vectorFromArray([new Date(0), new Date(1)], new DateMillisecond()), 16],
    ["Time32", vectorFromArray([1, 2], new TimeMillisecond()), 8],
    ["Timestamp", vectorFromArray([1, 2], new TimestampMillisecond()), 16],
    ["Duration", vectorFromArray([1n, 2n], new Duration(TimeUnit.SECOND)), 16],
    ["Int64", vectorFromArray([1n, 2n], new Int64()), 16],
    ["Dictionary", vectorFromArray(["a", "b"], new Dictionary(new Utf8(), new Int32())), 8],
    [
      "FixedSizeBinary",
      vectorFromArray([new Uint8Array(3), new Uint8Array(3)], new FixedSizeBinary(3)),
      6
    ],
    ["Utf8", vectorFromArray(["a", "bc"], new Utf8()), 12],
    ["LargeUtf8", vectorFromArray(["a", "bc"], new LargeUtf8()), 24],
    ["List", vectorFromArray([[1], [2]], new List(new Field("item", new Int32()))), 12]
  ]

  it.each(widths)("holds a %s buffer to the exact size of its rows", async (_, column, bytes) => {
    const messages = await messagesOf(new Table({ c: column }))
    const state: IpcStreamState = {}
    checkIpcHeader(messages[0].dataHeader, messages[0].dataBody, state)
    const { dataHeader, dataBody } = messages[messages.length - 1]
    expect(() => {
      checkIpcHeader(withBufferLength(dataHeader, 1, bytes), dataBody, state)
    }).not.toThrow()
    expect(() => {
      checkIpcHeader(withBufferLength(dataHeader, 1, bytes - 1), dataBody, state)
    }).toThrow(BOUNDS_MESSAGE)
  })

  it("refuses a nested node with more rows than the body has bits, without a schema", async () => {
    const list = vectorFromArray([[1], [2]], new List(new Field("item", new Int32())))
    const batch = (await patched(new Table({ list }), { node: 1, length: 2n ** 40n }))[1]
    expect(() => {
      checkIpcHeader(batch.dataHeader, batch.dataBody)
    }).toThrow(BOUNDS_MESSAGE)
  })

  it("refuses any top-level node with more rows than its batch", async () => {
    const table = new Table({ a: ints(1), b: ints(2) })
    const { state } = await opened(table)
    // The second column's buffer has room for both rows
    const batch = (await patched(table, { node: 1, length: 2n }))[1]
    expect(() => {
      checkIpcHeader(batch.dataHeader, batch.dataBody, state)
    }).toThrow(BOUNDS_MESSAGE)
  })

  it("refuses a batch whose buffers or nodes alone don't match its schema", async () => {
    const int = await opened(new Table({ c: ints(1) }))
    const text = await opened(new Table({ c: vectorFromArray(["a"], new Utf8()) }))
    const nulls = vectorFromArray([null], new Null())
    const intAndNull = await opened(new Table({ c: ints(1), d: nulls }))
    for (const [name, { state }, { batch }] of [
      ["a buffer too few", text, int],
      ["a buffer too many", int, text],
      ["a node too few", intAndNull, int],
      ["a node too many", int, intAndNull]
    ] as const) {
      const check = (): number => checkIpcHeader(batch.dataHeader, batch.dataBody, state)
      expect(check, name).toThrow(BOUNDS_MESSAGE)
    }
  })

  /** A record batch header with no nodes or buffers and an 8-byte body, which no writer sends. */
  function bareBatch(batch: { rows: number; version?: number; compressed?: boolean }): Uint8Array {
    const header = new Uint8Array(80)
    const view = new DataView(header.buffer)
    const u16s = (at: number, ...values: number[]): void => {
      values.forEach((value, index) => {
        view.setUint16(at + 2 * index, value, true)
      })
    }
    view.setUint32(0, 16, true) // the message table
    u16s(4, 12, 24, 4, 6, 8, 16) // its vtable: version, header type, header, body length
    view.setInt32(16, 12, true)
    view.setInt16(20, batch.version ?? 4, true)
    header[22] = 3 // RecordBatch
    view.setUint32(24, 32, true)
    view.setBigInt64(32, 8n, true)
    u16s(40, 12, 16, 8, 0, 0, batch.compressed === true ? 4 : 0) // the batch's vtable
    view.setInt32(56, 16, true)
    view.setUint32(60, 16, true) // its compression table
    view.setBigInt64(64, BigInt(batch.rows), true)
    u16s(72, 4, 4)
    view.setInt32(76, 4, true)
    return header
  }

  it("holds a compressed batch to a fixed row count, and any other to its body", () => {
    const check = (batch: Parameters<typeof bareBatch>[0]) => () =>
      checkIpcHeader(bareBatch(batch), new Uint8Array(8))
    expect(check({ rows: 64 })).not.toThrow()
    expect(check({ rows: 65 })).toThrow(BOUNDS_MESSAGE)
    expect(check({ rows: 2 ** 24, compressed: true })).not.toThrow()
    expect(check({ rows: 2 ** 24 + 1, compressed: true })).toThrow(BOUNDS_MESSAGE)
  })

  it("checks buffers against the schema only uncompressed, from metadata V5", async () => {
    const { state } = await opened(new Table({ c: ints(1) }))
    const check = (batch: Omit<Parameters<typeof bareBatch>[0], "rows">) => () =>
      checkIpcHeader(bareBatch({ rows: 1, ...batch }), new Uint8Array(8), state)
    expect(check({})).toThrow(BOUNDS_MESSAGE)
    expect(check({ compressed: true })).not.toThrow()
    expect(check({ version: 3 })).not.toThrow()
  })
})

describe("decodeFlightDataStream with a message smuggled in a batch body", () => {
  it("refuses an appended record batch and yields nothing", async () => {
    const { batches, error } = await decodeAll(await withSmuggledMessage())
    expect(error).toBeInstanceOf(FlightDecodeError)
    expect(batches).toHaveLength(0)
  })

  it("refuses an appended header with a forged nodes count before decoding it", async () => {
    const messages = await withSmuggledMessage((header) => {
      const view = new DataView(header.buffer, header.byteOffset, header.byteLength)
      expect(view.getUint32(nodesCountAt(header), true)).toBe(1)
      view.setUint32(nodesCountAt(header), 0xffffffff, true)
    })
    const started = performance.now()
    const { batches, error } = await decodeAll(messages)
    expect(performance.now() - started).toBeLessThan(1000)
    expect(error).toBeInstanceOf(FlightDecodeError)
    expect(batches).toHaveLength(0)
  }, 5000)
})
