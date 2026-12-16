/**
 * Checks on the values inside a decoded record batch. apache-arrow reads a
 * variable-width value as whatever bytes its two offsets select, clamping what
 * falls outside, and a dictionary index with no value behind it as null or
 * empty, so corrupt data decodes into plausible wrong values rather than an
 * error.
 */

import { type Data, DataType, type RecordBatch } from "apache-arrow"

import { FlightDecodeError } from "./errors.js"

/**
 * Check that a batch's values can be read: the offsets of every Utf8, Binary,
 * List and Map column, nested ones and dictionary values included, start at or
 * after 0, never decrease, and stay inside the values they index, and every
 * index of a dictionary column has a value in a dictionary that has arrived.
 *
 * @param batch - A batch apache-arrow has just decoded
 * @param checked - Dictionary chunks already checked for an earlier batch of the stream
 * @throws {FlightDecodeError} Naming the first field that is corrupt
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
  } else if (DataType.isDictionary(type)) {
    checkIndices(data, type.id, field)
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

function checkIndices(data: Data, id: number, field: string): void {
  // apache-arrow puts an empty dictionary in place of one it has not read
  const size = data.dictionary?.length ?? 0
  const indices = data.values as ArrayLike<bigint | number>
  for (let i = 0; i < data.length; i++) {
    const index = indices[i]
    if (!(index >= 0 && index < size) && data.getValid(i)) {
      throw new FlightDecodeError(
        size === 0
          ? `field "${field}" has values but its dictionary ${String(id)} has not arrived`
          : `field "${field}" has index ${String(index)} at row ${String(i)}, outside the ${String(size)} values of dictionary ${String(id)}`
      )
    }
  }
}
