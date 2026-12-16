/**
 * Checks on the values inside a decoded record batch. apache-arrow reads a
 * variable-width value as whatever bytes its two offsets select, clamping what
 * falls outside, so corrupt offsets decode into plausible wrong values rather
 * than an error.
 */

import { type Data, DataType, type RecordBatch } from "apache-arrow"

import { FlightDecodeError } from "./errors.js"

/**
 * Check that a batch's values can be read: the offsets of every Utf8, Binary,
 * List and Map column, nested ones and dictionary values included, start at or
 * after 0, never decrease, and stay inside the values they index.
 *
 * @param batch - A batch apache-arrow has just decoded
 * @param checked - Dictionary chunks already checked for an earlier batch of the stream
 * @throws {FlightDecodeError} Naming the first field whose offsets are corrupt
 */
export function checkBatchValues(batch: RecordBatch, checked: WeakSet<Data>): void {
  batch.schema.fields.forEach((field, i) => {
    checkData(batch.data.children[i] as Data | undefined, field.name, checked)
  })
}

function checkData(data: Data | undefined, field: string, checked: WeakSet<Data>): void {
  if (data === undefined) {
    return
  }
  const { type } = data
  if (
    DataType.isUtf8(type) ||
    DataType.isBinary(type) ||
    DataType.isLargeUtf8(type) ||
    DataType.isLargeBinary(type)
  ) {
    checkOffsets(data, (data.values as Uint8Array).length, field)
  } else if (DataType.isList(type) || DataType.isMap(type)) {
    checkOffsets(data, (data.children[0] as Data | undefined)?.length ?? 0, field)
  }

  const children = data.children as (Data | undefined)[]
  children.forEach((child, i) => {
    const { name } = type.children[i]
    checkData(child, `${field}.${name}`, checked)
  })
  for (const chunk of (data.dictionary?.data ?? []) as Data[]) {
    if (!checked.has(chunk)) {
      checked.add(chunk)
      checkData(chunk, field, checked)
    }
  }
}

function checkOffsets(data: Data, limit: number, field: string): void {
  // A column with no rows may leave out its one offset
  if (data.length === 0) {
    return
  }
  const offsets = data.valueOffsets as ArrayLike<bigint | number>
  let previous: bigint | number = 0
  for (let i = 0; i <= data.length; i++) {
    const offset = offsets[i]
    // Also false for an offset that is missing
    if (!(offset >= previous)) {
      throw new FlightDecodeError(
        `field "${field}" has corrupt offsets: offset ${String(i)} is ${String(offset)}, after ${String(previous)}`
      )
    }
    previous = offset
  }
  if (previous > limit) {
    throw new FlightDecodeError(
      `field "${field}" has corrupt offsets: they end at ${String(previous)}, past its ${String(limit)} values`
    )
  }
}
