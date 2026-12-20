import { create } from "@bufbuild/protobuf"
import {
  type DataType,
  Field,
  Int32,
  Int64,
  makeData,
  RecordBatch,
  Schema,
  Struct,
  Table
} from "apache-arrow"
import { describe, expect, it, vi } from "vitest"

import { FlightDecodeError, FlightError } from "../../../client/errors.js"
import type { FlightClient } from "../../../client/flight-client.js"
import { FlightSqlClient } from "../../../client/flight-sql-client.js"
import { decodeFlightDataToTable, encodeTableToFlightData } from "../../../client/ipc.js"
import {
  type FlightData,
  type FlightEndpoint,
  FlightEndpointSchema,
  FlightInfoSchema,
  TicketSchema
} from "../../../gen/arrow/flight/Flight_pb.js"

/** A two-row table of one column, `name`, typed and nullable as given. */
function table(nullable: boolean, name = "x", type: DataType = new Int32()): Table {
  const schema = new Schema([new Field(name, type, nullable)])
  const child =
    type instanceof Int64
      ? makeData({ type, length: 2, data: BigInt64Array.from([1n, 2n]) })
      : makeData({ type: new Int32(), length: 2, data: Int32Array.from([1, 2]) })
  const data = makeData({ type: new Struct(schema.fields), length: 2, children: [child] })
  return new Table([new RecordBatch(schema, data)])
}

/** A client whose query has one endpoint per table, each serving that table. */
function clientServing(...tables: Table[]): FlightSqlClient {
  const endpoint = tables.map((_, i) =>
    create(FlightEndpointSchema, {
      ticket: create(TicketSchema, { ticket: new Uint8Array([i]) })
    })
  )
  const flight = {
    doGet: vi.fn(),
    getFlightInfo: vi.fn().mockResolvedValue(create(FlightInfoSchema, { endpoint })),
    async *fetchEndpoint({ ticket }: FlightEndpoint): AsyncGenerator<FlightData> {
      yield* encodeTableToFlightData(tables[ticket!.ticket[0]])
    }
  }
  return new FlightSqlClient(flight as unknown as FlightClient)
}

describe("a result whose endpoints differ", () => {
  it("decodes endpoints differing only in nullability into one nullable table", async () => {
    const result = await clientServing(table(false), table(true)).query("SELECT x")

    expect(result.numRows).toBe(4)
    expect(result.schema.fields[0].nullable).toBe(true)
  })

  it("streams endpoints differing only in nullability with the field nullable from then on", async () => {
    const nullability: boolean[] = []
    for await (const batch of clientServing(table(false), table(true), table(false)).queryBatches(
      "SELECT x"
    )) {
      nullability.push(batch.schema.fields[0].nullable)
    }

    expect(nullability).toEqual([false, true, true])
  })

  it("refuses an endpoint with a renamed column, naming the endpoint", async () => {
    const error = await clientServing(table(false), table(false, "y"))
      .query("SELECT x")
      .catch((e: unknown) => e)

    expect(error).toBeInstanceOf(FlightDecodeError)
    expect((error as Error).message).toContain("endpoint 1")
  })

  it("refuses an endpoint with a retyped column through queryBatches, naming the endpoint", async () => {
    const batches = clientServing(table(false), table(false), table(false, "x", new Int64()))
    const error = await (async () => {
      for await (const _ of batches.queryBatches("SELECT x")) {
        // drain
      }
    })().catch((e: unknown) => e)

    expect(error).toBeInstanceOf(FlightDecodeError)
    expect((error as Error).message).toContain("endpoint 2")
  })
})

describe("decodeFlightDataToTable", () => {
  it("rejects an empty stream with a FlightError", async () => {
    // eslint-disable-next-line require-yield -- an empty stream
    async function* empty(): AsyncGenerator<FlightData> {
      await Promise.resolve()
    }

    await expect(decodeFlightDataToTable(empty())).rejects.toBeInstanceOf(FlightError)
  })

  it("rejects one stream whose schema changes to another column with FlightDecodeError", async () => {
    async function* joined(): AsyncGenerator<FlightData> {
      yield* encodeTableToFlightData(table(false))
      yield* encodeTableToFlightData(table(false, "y"))
    }

    await expect(decodeFlightDataToTable(joined())).rejects.toBeInstanceOf(FlightDecodeError)
  })
})
