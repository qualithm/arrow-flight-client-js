import { randomBytes } from "node:crypto"
import * as http2 from "node:http2"
import { type AddressInfo, connect, createServer, type Server, type Socket } from "node:net"

import { create } from "@bufbuild/protobuf"
import type { ConnectRouter } from "@connectrpc/connect"
import { connectNodeAdapter } from "@connectrpc/connect-node"
import { afterAll, beforeAll, describe, expect, it } from "vitest"

import { FlightClient } from "../../../client/flight-client.js"
import { FlightDataSchema, FlightService } from "../../../gen/arrow/flight/Flight_pb.js"

const MiB = 1024 * 1024
// Added in each direction, so a round trip costs twice this
const ONE_WAY_DELAY_MS = 5
const RTT_SECONDS = (2 * ONE_WAY_DELAY_MS) / 1000
// What a 64 KiB connection window allows at this round trip time
const DEFAULT_WINDOW_MIB_PER_SECOND = 64 / 1024 / RTT_SECONDS
// Well above the default window's cap, well below what a raised window reaches
const FLOOR_MIB_PER_SECOND = 5 * DEFAULT_WINDOW_MIB_PER_SECOND

// Random, so response compression cannot shrink it
const body = new Uint8Array(randomBytes(MiB))

// DoGet answers with as many 1 MiB FlightData messages as the ticket's first byte.
function routes(router: ConnectRouter): void {
  router.service(FlightService, {
    async *doGet(ticket) {
      for (let i = 0; i < ticket.ticket[0]; i++) {
        yield await Promise.resolve(create(FlightDataSchema, { dataBody: body }))
      }
    }
  })
}

// Forwards bytes after a fixed delay, keeping their order
function delayed(from: Socket, to: Socket): void {
  from.on("data", (chunk) => {
    setTimeout(() => {
      if (!to.destroyed) {
        to.write(chunk)
      }
    }, ONE_WAY_DELAY_MS)
  })
  from.on("close", () => {
    setTimeout(() => to.destroy(), ONE_WAY_DELAY_MS)
  })
  from.on("error", () => to.destroy())
}

let server: http2.Http2Server
let proxy: Server
let url: string
const sessions = new Set<http2.ServerHttp2Session>()
const sockets = new Set<Socket>()

beforeAll(async () => {
  server = http2.createServer(connectNodeAdapter({ routes }))
  server.on("session", (session) => {
    sessions.add(session)
    session.on("close", () => sessions.delete(session))
  })
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))
  const { port } = server.address() as AddressInfo

  proxy = createServer((downstream) => {
    const upstream = connect(port, "127.0.0.1")
    sockets.add(downstream).add(upstream)
    delayed(downstream, upstream)
    delayed(upstream, downstream)
  })
  await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve))
  url = `http://127.0.0.1:${String((proxy.address() as AddressInfo).port)}`
})

afterAll(async () => {
  for (const socket of sockets) {
    socket.destroy()
  }
  for (const session of sessions) {
    session.destroy()
  }
  await Promise.all(
    [proxy, server].map(
      async (s) =>
        new Promise<void>((resolve) =>
          s.close(() => {
            resolve()
          })
        )
    )
  )
})

async function read(client: FlightClient, sizeMiB: number): Promise<number> {
  let bytes = 0
  for await (const data of client.doGet({ ticket: new Uint8Array([sizeMiB]) })) {
    bytes += data.dataBody.byteLength
  }
  return bytes
}

describe("FlightClient receive window through a delayed link", () => {
  it("reads well above 64 KiB per round trip", async () => {
    const client = new FlightClient({ url, acceptCompression: [] })
    // Opens the session, so the measurement covers only the transfer
    await read(client, 1)

    const started = performance.now()
    const bytes = await read(client, 32)
    const seconds = (performance.now() - started) / 1000

    expect(bytes).toBe(32 * MiB)
    expect(bytes / MiB / seconds).toBeGreaterThan(FLOOR_MIB_PER_SECOND)
  })

  it("does not share a 64 KiB window across concurrent reads", async () => {
    const client = new FlightClient({ url, acceptCompression: [] })
    await read(client, 1)

    const started = performance.now()
    const sizes = await Promise.all([8, 8, 8, 8].map(async (size) => read(client, size)))
    const seconds = (performance.now() - started) / 1000

    const total = sizes.reduce((sum, size) => sum + size, 0)
    expect(total).toBe(32 * MiB)
    expect(total / MiB / seconds).toBeGreaterThan(FLOOR_MIB_PER_SECOND)
  })
})
