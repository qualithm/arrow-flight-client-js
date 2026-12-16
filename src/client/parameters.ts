import {
  type Data,
  DataType,
  Field,
  type Float,
  type Int,
  makeData,
  Precision,
  RecordBatch,
  Schema,
  Struct,
  util,
  Vector,
  vectorFromArray
} from "apache-arrow"

import { FlightError } from "./errors.js"
import { checkBatchSchemas, decodeIpcSchema } from "./ipc.js"

/**
 * Rewrites parameter batches to the schema a prepared statement declares.
 *
 * Parameters bind by position, so a batch's own column names don't matter.
 * Numbers and dictionary-encoded columns are converted to the declared type,
 * since `tableFromArrays` makes doubles and dictionaries of JavaScript arrays.
 * A column of any other type goes as it is, for the server to convert or refuse.
 *
 * @param parameterSchema - The statement's IPC-encoded parameter schema
 * @returns A function that rewrites one batch. It returns the batch unchanged
 * if the statement declares no parameters this client can decode
 */
export function parameterBinder(
  parameterSchema: Uint8Array
): (batch: RecordBatch, index: number) => RecordBatch {
  const declared = declaredParameters(parameterSchema)
  if (declared === undefined) {
    return (batch) => batch
  }

  return (batch, index) => {
    checkBatchSchemas([batch], batch.schema)
    const { fields } = batch.schema
    if (fields.length !== declared.length) {
      throw new FlightError(
        `parameter batch ${String(index)} has ${String(fields.length)} columns, the statement takes ${String(declared.length)} parameters`
      )
    }
    const columns = declared.map(({ name, type, nullable }, i) => {
      const label = `parameter ${String(i + 1)} ("${name}")`
      const [data] = convert(new Vector([batch.data.children[i]]), type as DataType, label)
        .data as Data[]
      return { field: new Field(name, data.type, nullable || fields[i].nullable), data }
    })
    const bound = columns.map(({ field }) => field)
    return new RecordBatch(
      new Schema(bound),
      makeData({
        type: new Struct(bound),
        length: batch.numRows,
        nullCount: 0,
        children: columns.map(({ data }) => data)
      })
    )
  }
}

/** The statement's parameters, or undefined where the server does not describe them. */
function declaredParameters(parameterSchema: Uint8Array): Field[] | undefined {
  if (parameterSchema.length === 0) {
    return undefined
  }
  try {
    const { fields } = decodeIpcSchema(parameterSchema)
    return fields.length === 0 ? undefined : fields
  } catch {
    // A type this client can't decode is no reason to refuse parameters the server may accept
    return undefined
  }
}

function convert(column: Vector, type: DataType, label: string): Vector {
  const own = column.type as DataType
  if (util.compareTypes(own, type)) {
    return column
  }
  if (DataType.isDictionary(own) && util.compareTypes(own.dictionary as DataType, type)) {
    return vectorFromArray([...column], type)
  }
  if (isNumber(own) && isNumber(type)) {
    const values = [...column] as (number | bigint | null)[]
    return vectorFromArray(
      values.map((value) => (value === null ? null : convertNumber(value, type, label))),
      type
    )
  }
  return column
}

/** Whether apache-arrow reads the type's values as JavaScript numbers or bigints, and builds it from them. */
function isNumber(type: DataType): type is Int | Float {
  return DataType.isInt(type) || (DataType.isFloat(type) && type.precision !== Precision.HALF)
}

/** Converts a number to the declared type, refusing one an integer type cannot hold. */
function convertNumber(value: number | bigint, type: Int | Float, label: string): number | bigint {
  if (DataType.isFloat(type)) {
    return Number(value)
  }
  const { bitWidth, isSigned } = type
  const integer = typeof value === "bigint" || Number.isInteger(value) ? BigInt(value) : undefined
  const fits =
    integer !== undefined &&
    (isSigned ? BigInt.asIntN(bitWidth, integer) : BigInt.asUintN(bitWidth, integer)) === integer
  if (!fits) {
    throw new FlightError(`${label} is ${String(type)} and cannot hold ${String(value)}`)
  }
  return bitWidth === 64 ? integer : Number(integer)
}
