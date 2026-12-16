import {
  type Data,
  DataType,
  type Decimal,
  type Dictionary,
  type FixedSizeList,
  makeVector,
  type Struct,
  type Table,
  type Timestamp,
  TimeUnit
} from "apache-arrow"

import { FlightDecodeError } from "./errors.js"

/**
 * How `toJsonRows` represents the values JavaScript has no exact type for.
 */
export type JsonRowsOptions = {
  /**
   * 64-bit integers, signed or unsigned.
   * - `string-if-unsafe`: a `number`, or a decimal string beyond ±(2^53 − 1),
   *   so the rows serialise with `JSON.stringify`
   * - `bigint`: always a `bigint`
   * @default "string-if-unsafe"
   */
  int64?: "bigint" | "string-if-unsafe"

  /**
   * Timestamps of every unit.
   * - `iso`: an ISO 8601 string with the unit's full precision, ending in `Z`
   *   when the column has a time zone and with no offset when it has none
   * - `epoch`: the integer count of the column's own unit since 1970-01-01,
   *   represented as `int64` says
   * @default "iso"
   */
  timestamp?: "iso" | "epoch"
}

type ValueReader = (index: number) => unknown

/** Fraction digits of a timestamp unit, indexed by `TimeUnit`. */
const FRACTION_DIGITS: Record<TimeUnit, number> = {
  [TimeUnit.SECOND]: 0,
  [TimeUnit.MILLISECOND]: 3,
  [TimeUnit.MICROSECOND]: 6,
  [TimeUnit.NANOSECOND]: 9
}

/** `±(2^53 − 1)`-safe integers as a number, the rest as a decimal string, unless bigint is asked for. */
function integerValue(value: bigint, options: JsonRowsOptions): bigint | number | string {
  if (options.int64 === "bigint") {
    return value
  }
  const number = Number(value)
  return Number.isSafeInteger(number) ? number : value.toString()
}

/** Joins little-endian 32-bit words into the two's complement integer they hold. */
function wordsToBigInt(words: Uint32Array): bigint {
  let value = 0n
  for (let i = words.length - 1; i >= 0; i--) {
    value = (value << 32n) | BigInt(words[i])
  }
  return BigInt.asIntN(words.length * 32, value)
}

/** Writes an unscaled decimal with its point placed `scale` digits from the right. */
function decimalString(unscaled: bigint, scale: number): string {
  if (scale <= 0) {
    return (unscaled * 10n ** BigInt(-scale)).toString()
  }
  const digits = (unscaled < 0n ? -unscaled : unscaled).toString().padStart(scale + 1, "0")
  const point = digits.length - scale
  return `${unscaled < 0n ? "-" : ""}${digits.slice(0, point)}.${digits.slice(point)}`
}

/** Writes a count of `type`'s unit since the epoch as ISO 8601, dropping no digit. */
function timestampString(value: bigint, type: Timestamp, column: string): string {
  const digits = FRACTION_DIGITS[type.unit]
  const perSecond = 10n ** BigInt(digits)
  const fraction = BigInt.asUintN(64, ((value % perSecond) + perSecond) % perSecond)
  const date = new Date(Number((value - fraction) / perSecond) * 1000)
  if (Number.isNaN(date.getTime())) {
    throw new FlightDecodeError(`timestamp in column "${column}" is outside the range of a date`)
  }
  const seconds = date.toISOString().slice(0, -".000Z".length)
  const suffix = digits === 0 ? "" : `.${fraction.toString().padStart(digits, "0")}`
  // Without a zone the value is a wall-clock time, not an instant
  const zone = (type.timezone ?? "") === "" ? "" : "Z"
  return `${seconds}${suffix}${zone}`
}

/** Builds the reader for one column chunk, descending into nested types. */
function valueReader(data: Data, column: string, options: JsonRowsOptions): ValueReader {
  const read = validValueReader(data, column, options)
  return (index) => (data.getValid(index) ? read(index) : null)
}

/** Builds a reader for a chunk's values that are not null. */
function validValueReader(data: Data, column: string, options: JsonRowsOptions): ValueReader {
  const { type } = data
  if (DataType.isDecimal(type)) {
    const { values, stride } = data as Data<Decimal>
    return (index) =>
      decimalString(
        wordsToBigInt(values.subarray(index * stride, (index + 1) * stride)),
        type.scale
      )
  }
  if (DataType.isTimestamp(type)) {
    const { values } = data as Data<Timestamp>
    return options.timestamp === "epoch"
      ? (index) => integerValue(values[index], options)
      : (index) => timestampString(values[index], type, column)
  }
  if (DataType.isDictionary(type)) {
    const { values, dictionary } = data as Data<Dictionary<DataType>>
    // Typed as number, but 64-bit indices are bigint
    const keys: ArrayLike<bigint | number> = values
    const chunks = dictionary?.data ?? []
    const readers = chunks.map((chunk) => ({
      length: chunk.length,
      read: valueReader(chunk as Data, column, options)
    }))
    return (index) => {
      let at = Number(keys[index])
      for (const { length, read } of readers) {
        if (at < length) {
          return read(at)
        }
        at -= length
      }
      return null
    }
  }
  if (DataType.isStruct(type)) {
    const { children } = data as Data<Struct>
    const readers = type.children.map(
      (field, i) => [field.name, valueReader(children[i], column, options)] as const
    )
    return (index) => Object.fromEntries(readers.map(([name, read]) => [name, read(index)]))
  }
  if (DataType.isList(type)) {
    const { children } = data
    const valueOffsets = data.valueOffsets as Int32Array
    const read = valueReader(children[0], column, options)
    return (index) => readRange(read, valueOffsets[index], valueOffsets[index + 1])
  }
  if (DataType.isFixedSizeList(type)) {
    const { children, stride } = data as Data<FixedSizeList>
    const read = valueReader(children[0], column, options)
    return (index) => readRange(read, index * stride, (index + 1) * stride)
  }

  const vector = makeVector(data)
  return (index) => {
    const value: unknown = vector.get(index)
    return typeof value === "bigint" ? integerValue(value, options) : value
  }
}

function readRange(read: ValueReader, start: number, end: number): unknown[] {
  return Array.from({ length: end - start }, (_, i) => read(start + i))
}

/**
 * Convert an Arrow Table into plain row objects without losing a digit.
 *
 * apache-arrow's own getters drop a decimal's scale and turn a microsecond or
 * nanosecond timestamp into fractional milliseconds. Here a Decimal becomes a
 * string with its scale applied, and 64-bit integers and timestamps become what
 * `options` says. The same rules apply inside List, FixedSizeList, Struct and
 * Dictionary values, which become arrays, objects and their decoded values.
 * Every other type keeps the value apache-arrow gives it.
 *
 * @param table - The table to convert, such as a Flight SQL query result
 * @param options - Representation of 64-bit integers and timestamps
 * @returns One object per row, keyed by column name
 * @throws {FlightDecodeError} If an `iso` timestamp is outside the range of a date
 *
 * @example
 * ```ts
 * const table = await client.query("SELECT id, price, created_at FROM orders")
 * toJsonRows(table)
 * // [{ id: 1, price: "1.50", created_at: "2026-11-20T10:40:00.123456Z" }]
 * ```
 */
export function toJsonRows(table: Table, options: JsonRowsOptions = {}): Record<string, unknown>[] {
  const rows: Record<string, unknown>[] = []
  for (const batch of table.batches) {
    const readers = batch.schema.fields.map(
      (field, i) => [field.name, valueReader(batch.data.children[i], field.name, options)] as const
    )
    for (let index = 0; index < batch.numRows; index++) {
      rows.push(Object.fromEntries(readers.map(([name, read]) => [name, read(index)])))
    }
  }
  return rows
}
