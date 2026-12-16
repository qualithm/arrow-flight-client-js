import {
  type Data,
  type DataType,
  Decimal,
  Dictionary,
  Field,
  FixedSizeList,
  Float64,
  Int32,
  Int64,
  List,
  makeData,
  makeVector,
  RecordBatch,
  Schema,
  Struct,
  Table,
  Timestamp,
  TimeUnit,
  Uint64,
  Utf8,
  vectorFromArray
} from "apache-arrow"
import { describe, expect, it } from "vitest"

import { FlightDecodeError } from "../../../client/errors.js"
import { toJsonRows } from "../../../client/json-rows.js"

function tableOf(columns: Record<string, Data>): Table {
  const fields = Object.entries(columns).map(([name, data]) => new Field(name, data.type, true))
  const children = Object.values(columns)
  const { length } = children[0]
  const schema = new Schema(fields)
  return new Table(
    new RecordBatch(schema, makeData({ type: new Struct(fields), length, nullCount: 0, children }))
  )
}

function decimals(unscaled: bigint[], precision: number, scale: number, bitWidth = 128): Data {
  const words = bitWidth / 32
  const values = new Uint32Array(unscaled.length * words)
  unscaled.forEach((value, row) => {
    for (let word = 0; word < words; word++) {
      values[row * words + word] = Number((value >> BigInt(32 * word)) & 0xffffffffn)
    }
  })
  return makeData({
    type: new Decimal(scale, precision, bitWidth),
    length: unscaled.length,
    nullCount: 0,
    data: values
  })
}

function timestamps(values: bigint[], unit: TimeUnit, timezone?: string): Data {
  return makeData({
    type: new Timestamp(unit, timezone),
    length: values.length,
    nullCount: 0,
    data: BigInt64Array.from(values)
  })
}

function column(data: Data, options?: Parameters<typeof toJsonRows>[1]): unknown[] {
  return toJsonRows(tableOf({ c: data }), options).map((row) => row.c)
}

describe("toJsonRows", () => {
  it("applies a decimal's scale", () => {
    expect(column(decimals([150n, -1n, 0n, -12345n], 10, 2))).toEqual([
      "1.50",
      "-0.01",
      "0.00",
      "-123.45"
    ])
  })

  it("keeps every digit of a Decimal(38,10) and a 256-bit decimal", () => {
    const wide = 10n ** 38n - 1n
    expect(column(decimals([wide, -wide], 38, 10))).toEqual([
      "9999999999999999999999999999.9999999999",
      "-9999999999999999999999999999.9999999999"
    ])
    expect(column(decimals([-(10n ** 70n)], 76, 0, 256))).toEqual([`-1${"0".repeat(70)}`])
  })

  it("writes trailing zeros for a negative scale", () => {
    expect(column(decimals([12n, -3n], 5, -2))).toEqual(["1200", "-300"])
  })

  it.each([
    [TimeUnit.SECOND, 1795219200n, "2026-11-21T00:00:00Z"],
    [TimeUnit.MILLISECOND, 1795219200123n, "2026-11-21T00:00:00.123Z"],
    [TimeUnit.MICROSECOND, 1795219200123456n, "2026-11-21T00:00:00.123456Z"],
    [TimeUnit.NANOSECOND, 1795219200123456789n, "2026-11-21T00:00:00.123456789Z"],
    [TimeUnit.MICROSECOND, -1n, "1969-12-31T23:59:59.999999Z"],
    [TimeUnit.NANOSECOND, -1_000_000_000n, "1969-12-31T23:59:59.000000000Z"]
  ])("writes a timestamp of unit %i at full precision", (unit, value, expected) => {
    expect(column(timestamps([value], unit, "UTC"))).toEqual([expected])
  })

  it("writes a timestamp with no time zone without an offset", () => {
    expect(column(timestamps([1795219200123456n], TimeUnit.MICROSECOND))).toEqual([
      "2026-11-21T00:00:00.123456"
    ])
  })

  it("returns epoch timestamps in the column's own unit", () => {
    const data = timestamps([1795219200123456n, 1795219200123456789n], TimeUnit.NANOSECOND, "UTC")
    expect(column(data, { timestamp: "epoch" })).toEqual([1795219200123456, "1795219200123456789"])
    expect(column(data, { timestamp: "epoch", int64: "bigint" })).toEqual([
      1795219200123456n,
      1795219200123456789n
    ])
  })

  it("refuses a timestamp no date can hold, naming the column", () => {
    const data = timestamps([2n ** 62n], TimeUnit.SECOND, "UTC")
    expect(() => column(data)).toThrow(FlightDecodeError)
    expect(() => column(data)).toThrow('column "c"')
  })

  it("never rounds a 64-bit integer", () => {
    const unsafe = 2n ** 53n + 1n
    const signed = makeData({
      type: new Int64(),
      length: 3,
      nullCount: 0,
      data: BigInt64Array.from([7n, unsafe, -unsafe])
    })
    expect(column(signed)).toEqual([7, "9007199254740993", "-9007199254740993"])
    expect(column(signed, { int64: "bigint" })).toEqual([7n, unsafe, -unsafe])

    const unsigned = makeData({
      type: new Uint64(),
      length: 1,
      nullCount: 0,
      data: BigUint64Array.from([2n ** 64n - 1n])
    })
    expect(column(unsigned)).toEqual(["18446744073709551615"])
  })

  it("keeps nulls, and the other types' values as they are", () => {
    const values = vectorFromArray([1.5, null], new Float64()).data[0]
    const ids = vectorFromArray([null, 2n ** 60n], new Int64()).data[0]
    const names = vectorFromArray(["a", "b"], new Utf8()).data[0]
    expect(toJsonRows(tableOf({ values, ids, names }))).toEqual([
      { values: 1.5, ids: null, names: "a" },
      { values: null, ids: "1152921504606846976", names: "b" }
    ])
  })

  it("converts every batch, sliced ones included", () => {
    const table = tableOf({ c: decimals([100n, 200n, 300n, 400n], 10, 2) })
    const joined = new Table([table.batches[0].slice(1, 3), table.batches[0].slice(3)])
    expect(toJsonRows(joined)).toEqual([{ c: "2.00" }, { c: "3.00" }, { c: "4.00" }])
  })

  it("converts values nested in lists, structs and dictionaries", () => {
    const price = decimals([150n, 275n, -1n], 10, 2)
    const item = (type: DataType): Field => new Field("item", type, true)

    const list = makeData({
      type: new List(item(price.type)),
      length: 2,
      nullCount: 0,
      valueOffsets: Int32Array.from([0, 1, 3]),
      child: price
    })
    expect(column(list)).toEqual([["1.50"], ["2.75", "-0.01"]])

    const pair = makeData({
      type: new FixedSizeList(3, item(price.type)),
      length: 1,
      nullCount: 0,
      child: price
    })
    expect(column(pair)).toEqual([["1.50", "2.75", "-0.01"]])

    const struct = makeData({
      type: new Struct([new Field("price", price.type, true)]),
      length: 3,
      nullCount: 0,
      children: [price]
    })
    expect(column(struct)).toEqual([{ price: "1.50" }, { price: "2.75" }, { price: "-0.01" }])

    const dictionary = makeData({
      type: new Dictionary(price.type, new Int32(), 1),
      length: 3,
      nullCount: 0,
      data: Int32Array.from([2, 0, 9]),
      dictionary: makeVector([price.slice(0, 2), price.slice(2, 1)])
    })
    expect(column(dictionary)).toEqual(["-0.01", "1.50", null])
  })

  it("keeps a column named __proto__", () => {
    const rows = toJsonRows(tableOf({ ["__proto__"]: decimals([1n], 10, 2) }))
    expect(Object.entries(rows[0])).toEqual([["__proto__", "0.01"]])
  })
})
