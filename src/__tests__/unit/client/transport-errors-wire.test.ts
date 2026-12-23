import { type AddressInfo, createServer, type Server, type Socket } from "node:net"

import { ConnectError } from "@connectrpc/connect"
import { afterAll, beforeAll, describe, expect, it } from "vitest"

import { FlightConnectionError } from "../../../client/errors.js"
import { FlightClient } from "../../../client/flight-client.js"
import { FlightSqlClient } from "../../../client/flight-sql-client.js"

let url: string

// A port that was just listened on and closed, so connecting to it is refused.
beforeAll(async () => {
  const server = createServer()
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))
  const { port } = server.address() as AddressInfo
  await new Promise<void>((resolve) =>
    server.close(() => {
      resolve()
    })
  )
  url = `http://127.0.0.1:${String(port)}`
})

async function rejection(operation: () => Promise<unknown>): Promise<unknown> {
  try {
    await operation()
  } catch (error) {
    return error
  }
  throw new Error("expected the operation to reject")
}

function expectConnectionError(error: unknown, expectedUrl = url): void {
  expect(FlightConnectionError.isError(error)).toBe(true)
  expect(error).toMatchObject({ url: expectedUrl })
  expect((error as FlightConnectionError).cause).toBeInstanceOf(ConnectError)
}

describe("FlightClient against a closed port", () => {
  it("rejects getFlightInfo with FlightConnectionError", async () => {
    const client = new FlightClient({ url })
    expectConnectionError(
      await rejection(async () => client.getFlightInfo({ type: "path", path: ["test"] }))
    )
  })

  it("rejects doGet with FlightConnectionError", async () => {
    const client = new FlightClient({ url })
    expectConnectionError(
      await rejection(async () => {
        for await (const _ of client.doGet({ ticket: new Uint8Array([1]) })) {
          // drain
        }
      })
    )
  })

  it("rejects a Flight SQL query with FlightConnectionError", async () => {
    const client = new FlightSqlClient({ url })
    expectConnectionError(await rejection(async () => client.query("SELECT 1")))
  })
})

/** One HTTP/2 frame on the connection's own stream. */
function frame(type: number, payload: Buffer): Buffer {
  const header = Buffer.alloc(9)
  header.writeUIntBE(payload.length, 0, 3)
  header.writeUInt8(type, 3)
  return Buffer.concat([header, payload])
}

/** Answers the first call on a connection with GOAWAY, as a server does to a client it finds abusive. */
function goAwayOnFirstCall(socket: Socket): void {
  const prefaceBytes = 24
  const frames = { headers: 1, settings: 4, goAway: 7 }
  const enhanceYourCalm = 11
  let received = Buffer.alloc(0)
  let offset = prefaceBytes
  socket.on("error", () => undefined)
  socket.write(frame(frames.settings, Buffer.alloc(0)))
  socket.on("data", (chunk: Buffer) => {
    received = Buffer.concat([received, chunk])
    while (received.length >= offset + 9) {
      const type = received.readUInt8(offset + 3)
      const streamId = received.readUInt32BE(offset + 5)
      if (type === frames.headers) {
        const payload = Buffer.alloc(8)
        payload.writeUInt32BE(streamId, 0)
        payload.writeUInt32BE(enhanceYourCalm, 4)
        socket.end(frame(frames.goAway, payload))
        return
      }
      offset += 9 + received.readUIntBE(offset, 3)
    }
  })
}

describe("FlightClient on a connection the server closes with GOAWAY", () => {
  let server: Server
  let goAwayUrl: string

  beforeAll(async () => {
    server = createServer(goAwayOnFirstCall)
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))
    goAwayUrl = `http://127.0.0.1:${String((server.address() as AddressInfo).port)}`
  })

  afterAll(() => {
    server.close()
  })

  it("rejects a unary call with FlightConnectionError", async () => {
    const client = new FlightClient({ url: goAwayUrl })
    const error = await rejection(async () =>
      client.getFlightInfo({ type: "path", path: ["test"] })
    )
    client.close()
    expectConnectionError(error, goAwayUrl)
    expect((error as Error).message).toMatch(
      /closed with error code (11|NGHTTP2_ENHANCE_YOUR_CALM)/
    )
  })

  it("rejects an update with FlightConnectionError", async () => {
    const client = new FlightSqlClient({ url: goAwayUrl })
    const error = await rejection(async () => client.executeUpdate("DELETE FROM t"))
    client.close()
    expectConnectionError(error, goAwayUrl)
  })
})
