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
    message: "flight data header has a length outside its bytes"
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
    const table = new Table({ name: vectorFromArray(["a", "b"]) })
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
