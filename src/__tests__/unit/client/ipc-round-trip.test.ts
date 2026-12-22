import { readFileSync } from "node:fs"
import { Readable } from "node:stream"

import { create } from "@bufbuild/protobuf"
import {
  type Data,
  Decimal,
  Dictionary,
  Field,
  Int32,
  Int64,
  List,
  makeData,
  RecordBatch,
  Schema,
  Struct,
  type Table,
  type Timestamp,
  TimestampMicrosecond,
  TimestampMillisecond,
  TimestampNanosecond,
  TimestampSecond,
  TimeUnit,
  Utf8,
  util,
  type Vector,
  vectorFromArray
} from "apache-arrow"
import fc from "fast-check"
import { describe, expect, it } from "vitest"

import { decodeFlightDataToTable, encodeRecordBatchesToFlightData } from "../../../client/ipc.js"
import { FlightDataSchema } from "../../../gen/arrow/flight/Flight_pb.js"

/** See `replay` in ipc-properties.test.ts: `FC_SEED` and `FC_PATH` run one failing case again. */
function replay(): fc.Parameters<unknown> {
  const seed = process.env.FC_SEED
  return seed === undefined ? {} : { seed: Number(seed), path: process.env.FC_PATH }
}

/** Sends each column as a batch of one nullable field, "c", and decodes the stream. */
async function roundTrip(...columns: Data[]): Promise<Vector> {
  const field = new Field("c", columns[0].type, true)
  const schema = new Schema([field])
  const batches = columns.map((column) => {
    const { length } = column
    const type = new Struct([field])
    return new RecordBatch(schema, makeData({ type, length, nullCount: 0, children: [column] }))
  })
  const table: Table = await decodeFlightDataToTable(
    encodeRecordBatchesToFlightData(batches, schema)
  )
  expect(util.compareTypes(table.schema.fields[0].type, columns[0].type)).toBe(true)
  const decoded = table.getChild("c")
  if (decoded === null) {
    throw new Error("the decoded table has no column c")
  }
  return decoded
}

const values = (vector: Vector): unknown[] => Array.from(vector, (value: unknown) => value)

/** The integer a Decimal128's four little-endian words hold, before its scale. */
const unscaled = (value: Uint32Array): bigint =>
  BigInt.asIntN(
    128,
    value.reduceRight((bits, word) => (bits << 32n) | BigInt(word), 0n)
  )

const MIN_INT64 = -(2n ** 63n)
const MAX_INT64 = 2n ** 63n - 1n
const arbInt64 = fc.bigInt({ min: MIN_INT64, max: MAX_INT64 })

describe("types a Flight SQL server sends, round-tripped", () => {
  it("keeps every Int64, past 2^53 too", async () => {
    const edges = [2n ** 53n + 1n, -(2n ** 53n) - 1n, MIN_INT64, MAX_INT64, null]
    expect(values(await roundTrip(vectorFromArray(edges, new Int64()).data[0]))).toEqual(edges)

    await fc.assert(
      fc.asyncProperty(fc.array(fc.option(arbInt64), { minLength: 1 }), async (ints) => {
        const decoded = await roundTrip(vectorFromArray(ints, new Int64()).data[0])
        expect(values(decoded)).toEqual(ints)
      }),
      replay()
    )
  })

  const units: [name: string, make: (zone: string) => Timestamp, unit: TimeUnit, ms: number][] = [
    ["second", (zone) => new TimestampSecond(zone), TimeUnit.SECOND, 1_700_000_000_000],
    ["millisecond", (zone) => new TimestampMillisecond(zone), TimeUnit.MILLISECOND, 1_700_000_000],
    ["microsecond", (zone) => new TimestampMicrosecond(zone), TimeUnit.MICROSECOND, 1_700_000],
    ["nanosecond", (zone) => new TimestampNanosecond(zone), TimeUnit.NANOSECOND, 1_700]
  ]

  it.each(units)("keeps a %s timestamp, its unit and its timezone", async (_, make, unit, ms) => {
    const column = (type: Timestamp, stamps: bigint[]): Data<Timestamp> =>
      makeData({
        type,
        length: stamps.length,
        nullCount: 0,
        data: BigInt64Array.from(stamps)
      })
    // The same count read in each unit gives that unit's milliseconds
    expect(values(await roundTrip(column(make("UTC"), [1_700_000_000n])))).toEqual([ms])

    await fc.assert(
      fc.asyncProperty(
        fc.array(arbInt64, { minLength: 1 }),
        fc.constantFrom("UTC", "Pacific/Auckland", "+05:30"),
        async (stamps, zone) => {
          const decoded = await roundTrip(column(make(zone), stamps))
          const type = decoded.type as Timestamp
          expect([type.unit, type.timezone]).toEqual([unit, zone])
          expect(Array.from(decoded.data[0].values as BigInt64Array)).toEqual(stamps)
        }
      ),
      replay()
    )
  })

  it("keeps every Decimal128 to its last digit", async () => {
    const max = 10n ** 38n - 1n
    const words = (value: bigint): number[] => {
      const bits = BigInt.asUintN(128, value)
      return [0n, 32n, 64n, 96n].map((shift) => Number((bits >> shift) & 0xffffffffn))
    }

    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.bigInt({ min: -max, max }), { minLength: 1 }),
        fc.integer({ min: 0, max: 38 }),
        async (decimals, scale) => {
          const type = new Decimal(scale, 38, 128)
          const { length } = decimals
          const data = Uint32Array.from(decimals.flatMap(words))
          const decoded = await roundTrip(makeData({ type, length, nullCount: 0, data }))
          const { scale: decodedScale, precision, bitWidth } = decoded.type as Decimal
          expect([decodedScale, precision, bitWidth]).toEqual([scale, 38, 128])
          expect((values(decoded) as Uint32Array[]).map(unscaled)).toEqual(decimals)
        }
      ),
      replay()
    )
  })

  it("keeps values whose dictionary each batch extends, replaces or shares", async () => {
    const type = new Dictionary(new Utf8(), new Int32(), 7)
    const arbWords = fc.array(fc.string(), { minLength: 1, maxLength: 5 })
    const arbBatch = fc.record({
      change: fc.constantFrom("extend", "replace", "share"),
      words: arbWords,
      picks: fc.array(fc.option(fc.nat()), { minLength: 1, maxLength: 10 })
    })

    await fc.assert(
      fc.asyncProperty(
        arbWords,
        fc.array(arbBatch, { minLength: 1, maxLength: 6 }),
        async (first, batches) => {
          let dictionary = vectorFromArray(first, new Utf8())
          const expected: (string | null)[] = []
          const columns = batches.map(({ change, words, picks }) => {
            if (change !== "share") {
              const next = vectorFromArray(words, new Utf8())
              dictionary = change === "extend" ? dictionary.concat(next) : next
            }
            const keys = picks.map((pick) => (pick === null ? null : pick % dictionary.length))
            expected.push(...keys.map((key) => (key === null ? null : dictionary.get(key))))
            const column = vectorFromArray(keys, new Int32()).data[0].clone(type)
            column.dictionary = dictionary
            return column
          })
          expect(values(await roundTrip(...columns))).toEqual(expected)
        }
      ),
      replay()
    )
  })

  it("keeps nested lists and structs, with nulls at each level", async () => {
    const point = new Struct([
      new Field("x", new Int64(), true),
      new Field("label", new Utf8(), true)
    ])
    const type = new List(new Field("item", point, true))
    const arbPoint = fc.record({ x: fc.option(arbInt64), label: fc.option(fc.string()) })
    const arbList = fc.array(fc.option(arbPoint), { maxLength: 5 })

    await fc.assert(
      fc.asyncProperty(fc.array(fc.option(arbList), { minLength: 1 }), async (lists) => {
        const decoded = await roundTrip(vectorFromArray(lists, type).data[0])
        const plain = values(decoded).map((list) =>
          list === null
            ? null
            : Array.from(list as Iterable<object | null>, (item) => item && { ...item })
        )
        expect(plain).toEqual(lists)
      }),
      replay()
    )
  })
})

describe("a stream arrow-rs wrote", () => {
  // Written by fixtures/arrow-rs.rs
  const messages = (
    JSON.parse(readFileSync(new URL("fixtures/arrow-rs.json", import.meta.url), "utf8")) as {
      header: string
      body: string
    }[]
  ).map(({ header, body }) =>
    create(FlightDataSchema, {
      dataHeader: Buffer.from(header, "base64"),
      dataBody: Buffer.from(body, "base64")
    })
  )

  it("decodes to the table arrow-rs encoded", async () => {
    // arrow-rs sends the flatbuffer unpadded, so its length need not be a multiple of 8
    expect(messages.some(({ dataHeader }) => dataHeader.length % 8 !== 0)).toBe(true)

    const table: Table = await decodeFlightDataToTable(Readable.from(messages))
    const column = (name: string): Vector => {
      const vector = table.getChild(name)
      if (vector === null) {
        throw new Error(`the decoded table has no column ${name}`)
      }
      return vector
    }
    const stamps = (name: string): bigint[] =>
      column(name).data.flatMap(({ values }) => Array.from(values as BigInt64Array))

    expect(String(table.schema)).toMatchInlineSnapshot(
      `"Schema<{ 0: id: Int64, 1: at: Timestamp<MICROSECOND, UTC>, 2: at_ns: Timestamp<NANOSECOND, +13:00>, 3: price: Decimal[38e+4], 4: tag: Dictionary<Int32, Utf8>, 5: list: List<Utf8>, 6: reading: Struct<{value:Float64, unit:Utf8}>, 7: count: Int64 }>"`
    )
    expect(table.batches.map(({ numRows }) => numRows)).toEqual([3, 2])
    expect(values(column("id"))).toEqual([MAX_INT64, null, -(2n ** 53n) - 1n, 4n, 5n])
    const micros = 1_700_000_000_123_456n
    expect(stamps("at")).toEqual([micros, micros + 1n, micros + 2n, micros, micros + 1n])
    const nanos = 1_700_000_000_123_456_789n
    expect(stamps("at_ns")).toEqual([nanos, nanos + 1n, nanos + 2n, nanos, nanos + 1n])
    const price = 12_345_678_901_234_567_890_123_456_789n
    expect((values(column("price")) as Uint32Array[]).map(unscaled)).toEqual([
      price,
      -price,
      -3n * price,
      price,
      -price
    ])
    // The second batch replaces the dictionary the first one uses
    expect(values(column("tag"))).toEqual(["red", "green", "red", "blue", null])
    const lists = values(column("list")) as (Iterable<string> | null)[]
    expect(lists.map((list) => list && Array.from(list))).toEqual([
      [],
      null,
      ["item0", "item1"],
      [],
      null
    ])
    expect((values(column("reading")) as object[]).map((reading) => ({ ...reading }))).toEqual([
      { value: 0.5, unit: "u0" },
      { value: null, unit: "u1" },
      { value: 2.5, unit: "u2" },
      { value: 0.5, unit: "u0" },
      { value: null, unit: "u1" }
    ])
    expect(values(column("count"))).toEqual([0n, 1n, null, 0n, 1n])
  })
})
