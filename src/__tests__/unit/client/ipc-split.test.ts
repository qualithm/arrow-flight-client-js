import {
  Dictionary,
  Field,
  Int8,
  Int16,
  Int32,
  makeData,
  makeVector,
  Message,
  RecordBatch,
  Schema,
  Struct,
  Table,
  tableFromArrays,
  Utf8,
  type Vector,
  vectorFromArray
} from "apache-arrow"
import { describe, expect, it } from "vitest"

import { FlightError } from "../../../client/errors.js"
import {
  decodeFlightDataToTable,
  DEFAULT_MAX_FLIGHT_DATA_BYTES,
  encodeRecordBatchesToFlightData,
  encodeTableToFlightData
} from "../../../client/ipc.js"
import type { FlightData } from "../../../gen/arrow/flight/Flight_pb.js"

const MiB = 1024 * 1024

async function collect(stream: AsyncIterable<FlightData>): Promise<FlightData[]> {
  const messages: FlightData[] = []
  for await (const message of stream) {
    messages.push(message)
  }
  return messages
}

async function* replay(messages: FlightData[]): AsyncGenerator<FlightData> {
  for (const message of messages) {
    yield await Promise.resolve(message)
  }
}

function messageBytes(message: FlightData): number {
  return message.dataHeader.length + message.dataBody.length
}

function rows(table: Table): unknown[] {
  return table.toArray().map((row: { toJSON: () => unknown }) => row.toJSON())
}

// About 10 MiB in one batch, most of it in the dictionary of a string column
// whose every value is unique
function largeTable(): Table {
  const count = 20_000
  const metric = Array.from({ length: count }, (_, i) =>
    i % 97 === 0 ? null : `metric-${String(i)}-${"x".repeat(500)}`
  )
  const device = Array.from({ length: count }, (_, i) => `device-${String(i % 7)}`)
  return new Table({
    seq: makeVector(Int32Array.from({ length: count }, (_, i) => i)),
    metric: vectorFromArray(metric, new Dictionary(new Utf8(), new Int32())),
    device: vectorFromArray(device, new Dictionary(new Utf8(), new Int8())),
    value: makeVector(Float64Array.from({ length: count }, (_, i) => i / 3))
  })
}

describe("encoding under maxFlightDataBytes", () => {
  it("splits a 10 MiB single-batch table into messages that each fit, losslessly", async () => {
    const table = largeTable()
    expect(table.batches).toHaveLength(1)

    const messages = await collect(encodeTableToFlightData(table))

    expect(messages.reduce((sum, m) => sum + messageBytes(m), 0)).toBeGreaterThan(10 * MiB)
    for (const message of messages) {
      expect(messageBytes(message)).toBeLessThanOrEqual(DEFAULT_MAX_FLIGHT_DATA_BYTES)
    }
    const decoded = await decodeFlightDataToTable(replay(messages))
    expect(decoded.numRows).toBe(table.numRows)
    expect(decoded.schema.fields.map((f) => [f.name, f.typeId])).toEqual(
      table.schema.fields.map((f) => [f.name, f.typeId])
    )
    expect(rows(decoded)).toEqual(rows(table))
  })

  it("honours a smaller cap", async () => {
    const table = largeTable().slice(0, 4000)
    const maxFlightDataBytes = 256 * 1024

    const messages = await collect(encodeTableToFlightData(table, { maxFlightDataBytes }))

    for (const message of messages) {
      expect(messageBytes(message)).toBeLessThanOrEqual(maxFlightDataBytes)
    }
    expect(rows(await decodeFlightDataToTable(replay(messages)))).toEqual(rows(table))
  })

  it("leaves a batch that fits as one record batch message", async () => {
    const table = new Table({
      id: makeVector(new Int32Array([1, 2, 3])),
      name: vectorFromArray(["a", "b", "a"], new Dictionary(new Utf8(), new Int32()))
    })

    const messages = await collect(encodeTableToFlightData(table))

    // Schema, one dictionary, one record batch
    expect(messages).toHaveLength(3)
    expect(rows(await decodeFlightDataToTable(replay(messages)))).toEqual(rows(table))
  })

  it("re-encodes 16-bit-keyed dictionaries with null rows", async () => {
    const values = Array.from({ length: 2000 }, (_, i) =>
      i % 5 === 0 ? null : `v${String(i % 1500)}-${"y".repeat(200)}`
    )
    const table = new Table({
      name: vectorFromArray(values, new Dictionary(new Utf8(), new Int16()))
    })

    const messages = await collect(
      encodeTableToFlightData(table, { maxFlightDataBytes: 64 * 1024 })
    )

    for (const message of messages) {
      expect(messageBytes(message)).toBeLessThanOrEqual(64 * 1024)
    }
    const decoded = await decodeFlightDataToTable(replay(messages))
    expect(decoded.batches.length).toBeGreaterThan(1)
    expect([...(decoded.getChild("name") ?? [])]).toEqual(values)
  })

  it("splits a batch without dictionary columns by rows", async () => {
    const table = tableFromArrays({ n: Float64Array.from({ length: 100_000 }, (_, i) => i) })

    const messages = await collect(
      encodeRecordBatchesToFlightData(table.batches, table.schema, {
        maxFlightDataBytes: 100 * 1024
      })
    )

    expect(messages.length).toBeGreaterThan(8)
    for (const message of messages) {
      expect(messageBytes(message)).toBeLessThanOrEqual(100 * 1024)
    }
    expect(rows(await decodeFlightDataToTable(replay(messages)))).toEqual(rows(table))
  })

  it("sends a dictionary once for the batches that share it, and only its new values after", async () => {
    const type = new Dictionary(new Utf8(), new Int32(), 900)
    const field = new Field("name", type, true)
    const schema = new Schema([field])
    const words = (...values: string[]): Vector<Utf8> => vectorFromArray(values, new Utf8())
    const batch = (keys: number[], dictionary: Vector<Utf8>): RecordBatch =>
      new RecordBatch(
        schema,
        makeData({
          type: new Struct([field]),
          length: keys.length,
          nullCount: 0,
          children: [
            makeData({ type, length: keys.length, data: Int32Array.from(keys), dictionary })
          ]
        })
      )

    const shared = words("a", "b")
    const batches = [
      batch([0, 1], shared),
      batch([1, 0], shared),
      batch([2, 0], shared.concat(words("c"))),
      batch([0], words("z"))
    ]
    const messages = await collect(encodeRecordBatchesToFlightData(batches, schema))

    const kinds = messages.map(({ dataHeader }) => {
      const message = Message.decode(dataHeader)
      if (message.isDictionaryBatch()) {
        return message.header().isDelta ? "delta" : "dictionary"
      }
      return message.isRecordBatch() ? "batch" : "schema"
    })
    expect(kinds).toEqual([
      "schema",
      "dictionary",
      "batch",
      "batch",
      "delta",
      "batch",
      "dictionary",
      "batch"
    ])

    const decoded = await decodeFlightDataToTable(replay(messages))
    expect([...(decoded.getChild("name") ?? [])]).toEqual(["a", "b", "b", "a", "c", "a", "z"])
  })

  it("refuses a row that cannot fit", async () => {
    const table = new Table({ s: vectorFromArray(["z".repeat(4096)], new Utf8()) })

    await expect(
      collect(encodeTableToFlightData(table, { maxFlightDataBytes: 1024 }))
    ).rejects.toThrow(
      /one row encodes to a \d+-byte flight data message, over maxFlightDataBytes 1024/
    )
  })

  it.each([0, -1, 1.5, Number.NaN])("refuses maxFlightDataBytes %s", async (maxFlightDataBytes) => {
    const table = tableFromArrays({ id: new Int32Array([1]) })

    await expect(
      collect(encodeTableToFlightData(table, { maxFlightDataBytes }))
    ).rejects.toBeInstanceOf(FlightError)
  })
})
