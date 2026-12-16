import {
  Binary,
  type Data,
  Dictionary,
  Field,
  Int32,
  LargeBinary,
  LargeUtf8,
  List,
  makeData,
  makeVector,
  Map_,
  RecordBatch,
  Schema,
  Struct,
  Utf8
} from "apache-arrow"
import { describe, expect, it } from "vitest"

import { FlightDecodeError } from "../../../client/errors.js"
import {
  type DecodeFlightDataOptions,
  decodeFlightDataToTable,
  encodeRecordBatchesToFlightData
} from "../../../client/ipc.js"
import { checkBatchValues } from "../../../client/ipc-values.js"

const bytes = (text: string): Uint8Array => new TextEncoder().encode(text)

/** A batch of one column, "c". */
function batchOf(column: Data): RecordBatch {
  const field = new Field("c", column.type, true)
  const { length } = column
  return new RecordBatch(
    new Schema([field]),
    makeData({ type: new Struct([field]), length, nullCount: 0, children: [column] })
  )
}

/** Sends one column through the encoder, which writes offsets as they are, and decodes it. */
async function roundTrip(
  column: Data,
  options?: DecodeFlightDataOptions
): Promise<(string | null)[]> {
  const batch = batchOf(column)
  const table = await decodeFlightDataToTable(
    encodeRecordBatchesToFlightData([batch], batch.schema),
    options
  )
  return Array.from(table.getChild("c") ?? [], (value: unknown) => JSON.stringify(value))
}

function utf8(offsets: number[], text = "aabbccdd"): Data<Utf8> {
  return makeData({
    type: new Utf8(),
    length: offsets.length - 1,
    nullCount: 0,
    valueOffsets: Int32Array.from(offsets),
    data: bytes(text)
  })
}

function listOf(offsets: number[], child: Data): Data<List> {
  return makeData({
    type: new List(new Field("item", child.type, true)),
    length: offsets.length - 1,
    nullCount: 0,
    valueOffsets: Int32Array.from(offsets),
    child
  })
}

const ints = (...values: number[]): Data<Int32> =>
  makeData({
    type: new Int32(),
    length: values.length,
    nullCount: 0,
    data: Int32Array.from(values)
  })

describe("decoding a column with corrupt offsets", () => {
  it.each([
    ["one that decreases", [0, 6, 2, 4, 8]],
    ["a negative one", [0, -4, 4, 6, 8]],
    ["a last one past the values", [0, 2, 4, 6, 1_000_000]]
  ])("refuses %s in a string column", async (_what, offsets) => {
    const decoded = roundTrip(utf8(offsets))
    await expect(decoded).rejects.toBeInstanceOf(FlightDecodeError)
    await expect(decoded).rejects.toThrow('field "c" has corrupt offsets')
  })

  it("refuses them in a list column", async () => {
    await expect(roundTrip(listOf([0, 5, 1, 6], ints(1, 2, 3, 4, 5, 6)))).rejects.toThrow(
      'field "c" has corrupt offsets: offset 2 is 1, after 5'
    )
    // The encoder would refuse to send a list that claims more items than it has
    expect(() => {
      checkBatchValues(batchOf(listOf([0, 2, 7], ints(1, 2, 3, 4, 5, 6))), new WeakSet())
    }).toThrow('field "c" has corrupt offsets: they end at 7, past its 6 values')
  })

  it("refuses them in every other variable-width type", async () => {
    const common = { length: 2, nullCount: 0, data: bytes("aabb") }
    const offsets32 = Int32Array.from([0, 3, 2])
    const offsets64 = BigInt64Array.from([0n, 3n, 2n])
    const entries = new Struct([
      new Field("key", new Int32(), false),
      new Field("value", new Int32(), true)
    ])
    const columns: Data[] = [
      makeData({ ...common, type: new Binary(), valueOffsets: offsets32 }),
      makeData({ ...common, type: new LargeUtf8(), valueOffsets: offsets64 }),
      makeData({ ...common, type: new LargeBinary(), valueOffsets: offsets64 }),
      makeData({
        type: new Map_(new Field("entries", entries, false)),
        length: 2,
        nullCount: 0,
        valueOffsets: offsets32,
        child: makeData({
          type: entries,
          length: 3,
          nullCount: 0,
          children: [ints(1, 2, 3), ints(4, 5, 6)]
        })
      })
    ]
    for (const column of columns) {
      await expect(roundTrip(column)).rejects.toThrow(
        'field "c" has corrupt offsets: offset 2 is 2, after 3'
      )
    }
  })

  it("names the nested field", async () => {
    await expect(roundTrip(listOf([0, 2, 4], utf8([0, 6, 2, 4, 8])))).rejects.toThrow(
      'field "c.item" has corrupt offsets'
    )
  })

  it("refuses them in a dictionary's values", async () => {
    const column = makeData({
      type: new Dictionary(new Utf8(), new Int32(), 7),
      length: 2,
      nullCount: 0,
      data: Int32Array.from([0, 1]),
      dictionary: makeVector(utf8([0, 6, 2]))
    })
    await expect(roundTrip(column)).rejects.toThrow('field "c" has corrupt offsets')
  })

  it("decodes them as apache-arrow would when validateValues is off", async () => {
    expect(await roundTrip(utf8([0, 6, 2, 4, 8]), { validateValues: false })).toEqual([
      '"aabbcc"',
      '""',
      '"bb"',
      '"ccdd"'
    ])
  })
})

describe("decoding a column with valid offsets", () => {
  it("keeps empty values, nulls, nested lists and spare values", async () => {
    expect(await roundTrip(utf8([0, 0, 2, 2, 8]))).toEqual(['""', '"aa"', '""', '"bbccdd"'])
    // Arrow lets the last offset stop short of the values buffer
    expect(await roundTrip(utf8([0, 2, 4]))).toEqual(['"aa"', '"bb"'])
    expect(await roundTrip(listOf([0, 0, 2], utf8([0, 2, 4])))).toEqual(["[]", '["aa","bb"]'])
  })

  it("accepts a column with no rows and no offsets", async () => {
    const empty = makeData({
      type: new Utf8(),
      length: 0,
      nullCount: 0,
      valueOffsets: new Int32Array(0),
      data: new Uint8Array(0)
    })
    expect(await roundTrip(empty)).toEqual([])
  })
})
