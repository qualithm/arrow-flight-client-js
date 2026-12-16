import * as http2 from "node:http2"
import type { AddressInfo } from "node:net"

import { create, fromBinary } from "@bufbuild/protobuf"
import { StringValueSchema } from "@bufbuild/protobuf/wkt"
import { Code, ConnectError, type ConnectRouter } from "@connectrpc/connect"
import { connectNodeAdapter } from "@connectrpc/connect-node"
import { afterAll, beforeAll, describe, expect, it } from "vitest"

import {
  FlightMessageSizeError,
  FlightServerError,
  FlightStatusCode
} from "../../../client/errors.js"
import { FlightClient } from "../../../client/flight-client.js"
import { FlightDataSchema, FlightService } from "../../../gen/arrow/flight/Flight_pb.js"

const MiB = 1024 * 1024

// A Flight server whose DoGet answers with one FlightData whose body is as many bytes as the ticket's first byte in MiB.
function routes(router: ConnectRouter): void {
  router.service(FlightService, {
    getFlightInfo() {
      throw new ConnectError("no such table", Code.NotFound, undefined, [
        { desc: StringValueSchema, value: { value: "tables/missing" } }
      ])
    },
    async *doGet(ticket) {
      yield await Promise.resolve(
        create(FlightDataSchema, { dataBody: new Uint8Array(ticket.ticket[0] * MiB) })
      )
    }
  })
}

let server: http2.Http2Server
let url: string
const sessions = new Set<http2.ServerHttp2Session>()

beforeAll(async () => {
  server = http2.createServer(connectNodeAdapter({ routes }))
  server.on("session", (session) => {
    sessions.add(session)
    session.on("close", () => sessions.delete(session))
  })
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))
  url = `http://127.0.0.1:${String((server.address() as AddressInfo).port)}`
})

afterAll(async () => {
  // A refused stream can leave its session open, and close() waits for every session.
  for (const session of sessions) {
    session.destroy()
  }
  await new Promise<void>((resolve) =>
    server.close(() => {
      resolve()
    })
  )
})

async function collect(client: FlightClient, sizeMiB: number): Promise<number> {
  let bytes = 0
  for await (const data of client.doGet({ ticket: new Uint8Array([sizeMiB]) })) {
    bytes += data.dataBody.byteLength
  }
  return bytes
}

describe("FlightClient message size over the wire", () => {
  it.each([
    ["uncompressed", []],
    ["gzip-compressed", undefined]
  ])(
    "refuses a %s FlightData message larger than readMaxBytes and returns nothing",
    async (_, acceptCompression) => {
      const client = new FlightClient({ url, readMaxBytes: MiB, acceptCompression })
      const received: unknown[] = []

      const read = (async () => {
        for await (const data of client.doGet({ ticket: new Uint8Array([2]) })) {
          received.push(data)
        }
      })()

      await expect(read).rejects.toThrow(FlightMessageSizeError)
      await expect(read).rejects.toThrow(/readMaxBytes 1048576/)
      await expect(read).rejects.toMatchObject({ limit: "readMaxBytes", limitBytes: MiB })
      expect(received).toHaveLength(0)
    }
  )

  it("reads a FlightData message within readMaxBytes", async () => {
    const client = new FlightClient({ url, readMaxBytes: 2 * MiB })

    await expect(collect(client, 1)).resolves.toBe(MiB)
  })
})

describe("FlightClient server errors over the wire", () => {
  it("carries the status code, the server's message and the details it attached", async () => {
    const client = new FlightClient({ url })
    const error: unknown = await client
      .getFlightInfo({ type: "path", path: ["missing"] })
      .catch((caught: unknown) => caught)

    expect(error).toBeInstanceOf(FlightServerError)
    const { code, message, details, statusDetails } = error as FlightServerError
    expect(code).toBe(FlightStatusCode.NotFound)
    expect(message).toBe("getFlightInfo failed: [not_found] no such table")
    expect(details).toBe("no such table")
    expect(statusDetails.map(({ type }) => type)).toEqual([StringValueSchema.typeName])
    expect(fromBinary(StringValueSchema, statusDetails[0].value).value).toBe("tables/missing")
  })
})
