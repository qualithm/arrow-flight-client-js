import * as http2 from "node:http2"
import type { AddressInfo } from "node:net"

import { create, fromBinary, toBinary } from "@bufbuild/protobuf"
import { AnySchema, anyUnpack } from "@bufbuild/protobuf/wkt"
import type { ConnectRouter } from "@connectrpc/connect"
import { connectNodeAdapter } from "@connectrpc/connect-node"
import { tableFromArrays } from "apache-arrow"
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest"

import { withDescriptor } from "../../../client/descriptor.js"
import { FlightClient } from "../../../client/flight-client.js"
import { FlightSqlClient } from "../../../client/flight-sql-client.js"
import { decodeFlightDataToTable, encodeTableToFlightData } from "../../../client/ipc.js"
import {
  type FlightData,
  FlightDescriptor_DescriptorType as DescriptorType,
  FlightService,
  PutResultSchema
} from "../../../gen/arrow/flight/Flight_pb.js"
import {
  CommandPreparedStatementUpdateSchema,
  CommandStatementUpdateSchema,
  DoPutUpdateResultSchema
} from "../../../gen/arrow/flight/FlightSql_pb.js"

/** The upload the server last decoded. */
let received: FlightData[] = []
/** The results it answers with, as row counts. */
let counts: bigint[] = []

function routes(router: ConnectRouter): void {
  router.service(FlightService, {
    async *doPut(requests) {
      received = []
      for await (const request of requests) {
        received.push(request)
      }
      for (const recordCount of counts) {
        yield create(PutResultSchema, {
          appMetadata: toBinary(
            DoPutUpdateResultSchema,
            create(DoPutUpdateResultSchema, { recordCount })
          )
        })
      }
    }
  })
}

let server: http2.Http2Server
let client: FlightClient
let sql: FlightSqlClient

beforeAll(async () => {
  server = http2.createServer(connectNodeAdapter({ routes }))
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))
  client = new FlightClient({
    url: `http://127.0.0.1:${String((server.address() as AddressInfo).port)}`
  })
  sql = new FlightSqlClient(client)
})

beforeEach(() => {
  counts = [2n]
})

afterAll(async () => {
  client.close()
  await new Promise<void>((resolve) =>
    server.close(() => {
      resolve()
    })
  )
})

const table = tableFromArrays({ a: Int32Array.from([4242, 7]), b: Int32Array.from([1, 2]) })

async function receivedRows(): Promise<unknown[]> {
  async function* messages(): AsyncGenerator<FlightData> {
    for (const message of received) {
      yield await Promise.resolve(message)
    }
  }
  const decoded = await decodeFlightDataToTable(messages())
  return decoded.toArray().map((row: { toJSON: () => unknown }) => row.toJSON())
}

describe("uploads as the server decodes them", () => {
  it("carry a path descriptor on the first message and the table after it", async () => {
    const upload = withDescriptor(encodeTableToFlightData(table), {
      type: "path",
      path: ["my", "table"]
    })
    for await (const _ of client.doPut(upload)) {
      // drain
    }

    expect(received[0].flightDescriptor).toMatchObject({
      type: DescriptorType.PATH,
      path: ["my", "table"]
    })
    expect(received.slice(1).map(({ flightDescriptor }) => flightDescriptor)).toEqual([undefined])
    expect(await receivedRows()).toEqual([
      { a: 4242, b: 1 },
      { a: 7, b: 2 }
    ])
  })

  it("carry a prepared update's command and parameters", async () => {
    const statement = {
      handle: new Uint8Array([9, 9]),
      datasetSchema: new Uint8Array(),
      parameterSchema: new Uint8Array()
    }
    expect(await sql.executePreparedUpdate(statement, table.batches)).toEqual({ recordCount: 2n })

    const { type, cmd } = received[0].flightDescriptor ?? {}
    expect(type).toBe(DescriptorType.CMD)
    const command = anyUnpack(
      fromBinary(AnySchema, cmd ?? new Uint8Array()),
      CommandPreparedStatementUpdateSchema
    )
    expect(command?.preparedStatementHandle).toEqual(statement.handle)
    expect(await receivedRows()).toEqual([
      { a: 4242, b: 1 },
      { a: 7, b: 2 }
    ])
  })

  it("carry only the command for an update with no parameters", async () => {
    await sql.executeUpdate("DELETE FROM t")
    expect(received).toHaveLength(1)
    const [{ flightDescriptor, dataHeader, dataBody }] = received
    const command = anyUnpack(
      fromBinary(AnySchema, flightDescriptor?.cmd ?? new Uint8Array()),
      CommandStatementUpdateSchema
    )
    expect(command?.query).toBe("DELETE FROM t")
    expect([dataHeader.length, dataBody.length]).toEqual([0, 0])
  })
})

describe("an update's row count", () => {
  it.each([
    ["an update of no rows", [0n], 0n],
    ["a count the server does not know", [-1n], -1n],
    ["no result at all", [], -1n]
  ])("reads %s", async (_what, sent, recordCount) => {
    counts = sent
    expect(await sql.executeUpdate("UPDATE t SET a = 1")).toEqual({ recordCount })
  })
})
