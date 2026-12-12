import {
  type Data,
  type DataType,
  Field,
  Int32,
  makeData,
  RecordBatch,
  Schema,
  Struct,
  Table,
  vectorFromArray
} from "apache-arrow"
import { describe, expect, it } from "vitest"

import { FlightDecodeError } from "../../../client/errors.js"
import { decodeFlightDataStream, encodeTableToFlightData } from "../../../client/ipc.js"
import { checkIpcHeader } from "../../../client/ipc-bounds.js"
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
