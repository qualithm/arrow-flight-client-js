import * as http2 from "node:http2"
import type { AddressInfo } from "node:net"

import { create, fromBinary, toBinary } from "@bufbuild/protobuf"
import { AnySchema, anyUnpack } from "@bufbuild/protobuf/wkt"
import type { ConnectRouter } from "@connectrpc/connect"
import { connectNodeAdapter } from "@connectrpc/connect-node"
import {
  type DataType,
  Field,
  Float32,
  Int16,
  Int64,
  Null,
  RecordBatch,
  Schema,
  type Table,
  tableFromArrays,
  Uint8,
  Utf8
} from "apache-arrow"
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest"

import { FlightError } from "../../../client/errors.js"
import { FlightSqlClient, type PreparedStatement } from "../../../client/flight-sql-client.js"
import { decodeFlightDataToTable, encodeRecordBatchesToFlightData } from "../../../client/ipc.js"
import {
  type FlightData,
  type FlightDescriptor,
  FlightInfoSchema,
  FlightService,
  PutResultSchema
} from "../../../gen/arrow/flight/Flight_pb.js"
import {
  CommandPreparedStatementQuerySchema,
  CommandPreparedStatementUpdateSchema,
  DoPutPreparedStatementResultSchema,
  DoPutUpdateResultSchema
} from "../../../gen/arrow/flight/FlightSql_pb.js"
import { collectFlightData } from "../../../testing/builders.js"
import { asyncIterable } from "../../../testing/streams.js"

/** The calls the server got, each with the prepared statement handle it carried. */
let calls: [call: string, handle: number[]][] = []
/** The last upload, as the server decoded it. */
let bound: Table | undefined
/**
 * The handle the server answers a binding with. "none" answers without a
 * result, and "parameter" makes the first bound value the handle.
 */
let nextHandle: Uint8Array | undefined | "none" | "parameter"
/** The encoded schema of every query's empty result. */
let resultSchema: Uint8Array

function commandHandle(descriptor: FlightDescriptor | undefined): number[] {
  const any = fromBinary(AnySchema, descriptor?.cmd ?? new Uint8Array())
  const command =
    anyUnpack(any, CommandPreparedStatementQuerySchema) ??
    anyUnpack(any, CommandPreparedStatementUpdateSchema)
  return [...(command?.preparedStatementHandle ?? [])]
}

function routes(router: ConnectRouter): void {
  router.service(FlightService, {
    async *doPut(requests) {
      const received: FlightData[] = []
      for await (const request of requests) {
        received.push(request)
      }
      const [{ flightDescriptor }] = received
      calls.push(["doPut", commandHandle(flightDescriptor)])
      bound = await decodeFlightDataToTable(asyncIterable(received))
      const any = fromBinary(AnySchema, flightDescriptor?.cmd ?? new Uint8Array())
      if (anyUnpack(any, CommandPreparedStatementUpdateSchema) !== undefined) {
        const result = create(DoPutUpdateResultSchema, { recordCount: BigInt(bound.numRows) })
        yield create(PutResultSchema, { appMetadata: toBinary(DoPutUpdateResultSchema, result) })
      } else if (nextHandle !== "none") {
        const result = create(DoPutPreparedStatementResultSchema, {
          preparedStatementHandle:
            nextHandle === "parameter"
              ? new Uint8Array([Number(bound.getChildAt(0)?.get(0))])
              : nextHandle
        })
        yield create(PutResultSchema, {
          appMetadata: toBinary(DoPutPreparedStatementResultSchema, result)
        })
      }
    },
    getFlightInfo(descriptor) {
      calls.push(["getFlightInfo", commandHandle(descriptor)])
      return create(FlightInfoSchema, { schema: resultSchema })
    }
  })
}

let server: http2.Http2Server
let sql: FlightSqlClient

beforeAll(async () => {
  resultSchema = await encodeSchema(new Schema([new Field("id", new Int64())]))
  server = http2.createServer(connectNodeAdapter({ routes }))
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))
  sql = new FlightSqlClient({
    url: `http://127.0.0.1:${String((server.address() as AddressInfo).port)}`
  })
})

beforeEach(() => {
  calls = []
  bound = undefined
  nextHandle = "none"
})

afterAll(async () => {
  sql.close()
  await new Promise<void>((resolve) =>
    server.close(() => {
      resolve()
    })
  )
})

async function encodeSchema(schema: Schema): Promise<Uint8Array> {
  const [{ dataHeader }] = await collectFlightData(encodeRecordBatchesToFlightData([], schema))
  return dataHeader
}

/** A prepared statement whose parameters are `$1`, `$2`, … of the given types. */
async function statementOf(...types: DataType[]): Promise<PreparedStatement> {
  const fields = types.map((type, i) => new Field(`$${String(i + 1)}`, type, true))
  return {
    handle: new Uint8Array([1]),
    datasetSchema: new Uint8Array(),
    parameterSchema: await encodeSchema(new Schema(fields))
  }
}

const rows = (table: Table | undefined): unknown[] =>
  (table?.toArray() ?? []).map((row: { toJSON: () => unknown }) => row.toJSON())

describe("a prepared query's parameters", () => {
  it("are bound before the query runs, with the handle the server answers", async () => {
    nextHandle = new Uint8Array([2])
    const statement = await statementOf(new Int64())

    await sql.executePrepared(statement, tableFromArrays({ id: [42] }).batches)

    expect(calls).toEqual([
      ["doPut", [1]],
      ["getFlightInfo", [2]]
    ])
    expect(rows(bound)).toEqual([{ $1: 42n }])
    expect(statement.handle).toEqual(new Uint8Array([2]))
  })

  it("run each of two executions at once with its own binding", async () => {
    nextHandle = "parameter"
    const statement = await statementOf(new Int64())
    await Promise.all(
      [5, 6].map(async (id) =>
        sql.executePrepared(statement, tableFromArrays({ id: [id] }).batches)
      )
    )
    const run = calls.filter(([call]) => call === "getFlightInfo").map(([, handle]) => handle)
    expect(run.sort()).toEqual([[5], [6]])
  })

  it.each([
    ["a result with no handle", undefined],
    ["no result", "none" as const]
  ])("leave the handle alone when the server answers with %s", async (_what, answer) => {
    nextHandle = answer
    const statement = await statementOf(new Int64())
    for await (const _ of sql.executePreparedStream(
      statement,
      tableFromArrays({ id: [42] }).batches
    )) {
      // drain
    }
    expect(calls).toEqual([
      ["doPut", [1]],
      ["getFlightInfo", [1]]
    ])
  })

  it.each([
    ["left out", undefined],
    ["an empty array", []]
  ])("open no upload when %s", async (_what, parameters) => {
    await sql.executePrepared(await statementOf(new Int64()), parameters)
    expect(calls).toEqual([["getFlightInfo", [1]]])
  })
})

describe("parameters sent under the declared schema", () => {
  it("take its names, and its types for numbers and dictionary-encoded strings", async () => {
    const declared = [new Int64(), new Int16(), new Float32(), new Utf8()]
    const { batches } = tableFromArrays({
      a: [1, null],
      b: BigInt64Array.from([-2n, 3n]),
      c: Int32Array.from([4, 5]),
      d: ["x", null]
    })

    const result = await sql.executePreparedUpdate(await statementOf(...declared), batches)

    expect(result.recordCount).toBe(2n)
    expect(bound?.schema.fields.map(String)).toEqual([
      "$1: Int64",
      "$2: Int16",
      "$3: Float32",
      "$4: Utf8"
    ])
    expect(rows(bound)).toEqual([
      { $1: 1n, $2: -2, $3: 4, $4: "x" },
      { $1: null, $2: 3, $3: 5, $4: null }
    ])
  })

  it("convert batches of a lazy source, an empty one too", async () => {
    const table = tableFromArrays({ id: [1, 2, 3] })
    const source = asyncIterable([table.slice(0, 1), table.slice(1, 1), table.slice(1, 3)])
    async function* batches(): AsyncGenerator<RecordBatch> {
      for await (const part of source) {
        yield part.batches.at(0) ?? new RecordBatch(table.schema)
      }
    }
    await sql.executePreparedUpdate(await statementOf(new Int64()), batches())
    expect(rows(bound)).toEqual([{ $1: 1n }, { $1: 2n }, { $1: 3n }])
  })

  it("keep a type the server could not infer or this client does not convert", async () => {
    const { batches } = tableFromArrays({ a: [1.5], b: [2.5] })
    await sql.executePreparedUpdate(await statementOf(new Null(), new Utf8()), batches)
    expect(bound?.schema.fields.map(String)).toEqual(["$1: Float64", "$2: Float64"])
    expect(rows(bound)).toEqual([{ $1: 1.5, $2: 2.5 }])
  })

  it.each([
    ["is absent", new Uint8Array()],
    ["cannot be decoded", new Uint8Array([1, 2, 3])]
  ])("go as they are when it %s", async (_what, parameterSchema) => {
    const statement = { ...(await statementOf(new Int64())), parameterSchema }
    await sql.executePreparedUpdate(statement, tableFromArrays({ a: [1] }).batches)
    expect(rows(bound)).toEqual([{ a: 1 }])
  })

  it.each([
    ["a fraction", [1.5], 'parameter 1 ("$1") is Uint8 and cannot hold 1.5'],
    ["a number out of range", [256], 'parameter 1 ("$1") is Uint8 and cannot hold 256'],
    ["a negative one", [-1], 'parameter 1 ("$1") is Uint8 and cannot hold -1']
  ])("are refused before any is sent for %s", async (_what, a, message) => {
    const statement = await statementOf(new Uint8())
    const run = sql.executePrepared(statement, tableFromArrays({ a }).batches)
    await expect(run).rejects.toThrow(new FlightError(message))
    expect(calls).toEqual([])
  })

  it("are refused when a batch has another number of columns", async () => {
    const statement = await statementOf(new Int64(), new Int64())
    const run = sql.executePrepared(statement, tableFromArrays({ a: [1] }).batches)
    await expect(run).rejects.toThrow("parameter batch 0 has 1 columns, the statement takes 2")
    expect(calls).toEqual([])
  })
})
