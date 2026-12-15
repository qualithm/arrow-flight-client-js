import * as http2 from "node:http2"
import { type AddressInfo, connect, createServer, type Server, type Socket } from "node:net"

import { create } from "@bufbuild/protobuf"
import type { ConnectRouter } from "@connectrpc/connect"
import { connectNodeAdapter } from "@connectrpc/connect-node"
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest"

import { FlightConnectionError } from "../../../client/errors.js"
import { FlightClient } from "../../../client/flight-client.js"
import {
  type FlightData,
  FlightDataSchema,
  FlightService,
  PutResultSchema
} from "../../../gen/arrow/flight/Flight_pb.js"

const PING_INTERVAL_MS = 200
const PING_TIMEOUT_MS = 200
// Timer and scheduling slack on a loaded CI runner
const SLACK_MS = 1000

function routes(router: ConnectRouter): void {
  router.service(FlightService, {
    async *doGet() {
      yield await Promise.resolve(create(FlightDataSchema, { dataBody: new Uint8Array([1]) }))
    },
    async *doPut(requests) {
      for await (const request of requests) {
        yield create(PutResultSchema, { appMetadata: request.appMetadata })
      }
    }
  })
}

let server: http2.Http2Server
let proxy: Server
let url: string
// While set, the proxy drops every byte in both directions, as a peer that
// died without FIN or RST would
let blackHole = false
const sessions = new Set<http2.ServerHttp2Session>()
const sockets = new Set<Socket>()
const clients: FlightClient[] = []

function forward(from: Socket, to: Socket): void {
  from.on("data", (chunk) => {
    if (!blackHole && !to.destroyed) {
      to.write(chunk)
    }
  })
  from.on("close", () => to.destroy())
  from.on("error", () => to.destroy())
}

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
    forward(downstream, upstream)
    forward(upstream, downstream)
  })
  await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve))
  url = `http://127.0.0.1:${String((proxy.address() as AddressInfo).port)}`
})

afterEach(() => {
  blackHole = false
  for (const client of clients.splice(0)) {
    client.close()
  }
  for (const socket of sockets) {
    socket.destroy()
  }
  sockets.clear()
})

afterAll(async () => {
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

function newClient(): FlightClient {
  const client = new FlightClient({
    url,
    pingIntervalMs: PING_INTERVAL_MS,
    pingTimeoutMs: PING_TIMEOUT_MS,
    // No deadline, so only the keepalive ping can end a stalled call
    timeoutMs: 0
  })
  clients.push(client)
  return client
}

async function warmUp(client: FlightClient): Promise<void> {
  for await (const data of client.doGet({ ticket: new Uint8Array([1]) })) {
    expect(data.dataBody.byteLength).toBe(1)
  }
}

async function* onePut(): AsyncIterable<FlightData> {
  yield await Promise.resolve(
    create(FlightDataSchema, { appMetadata: new Uint8Array([7]), dataBody: new Uint8Array(16) })
  )
}

async function drain(results: AsyncIterable<unknown>): Promise<void> {
  for await (const _ of results) {
    // results are not needed
  }
}

async function elapsedRejection(call: Promise<void>): Promise<{ error: unknown; ms: number }> {
  const started = performance.now()
  try {
    await call
  } catch (error) {
    return { error, ms: performance.now() - started }
  }
  throw new Error("call settled without an error")
}

describe("FlightClient keepalive on an unresponsive connection", () => {
  it("rejects a DoPut within ping interval plus timeout", async () => {
    const client = newClient()
    await warmUp(client)

    blackHole = true
    const { error, ms } = await elapsedRejection(drain(client.doPut(onePut())))

    expect(error).toBeInstanceOf(FlightConnectionError)
    expect(ms).toBeLessThan(PING_INTERVAL_MS + PING_TIMEOUT_MS + SLACK_MS)
  })

  it("rejects a DoGet within ping interval plus timeout", async () => {
    const client = newClient()
    await warmUp(client)

    blackHole = true
    const { error, ms } = await elapsedRejection(
      drain(client.doGet({ ticket: new Uint8Array([1]) }))
    )

    expect(error).toBeInstanceOf(FlightConnectionError)
    expect(ms).toBeLessThan(PING_INTERVAL_MS + PING_TIMEOUT_MS + SLACK_MS)
  })

  it("keeps a responsive connection open past several ping intervals", async () => {
    const client = newClient()
    await warmUp(client)

    await new Promise((resolve) => setTimeout(resolve, 3 * PING_INTERVAL_MS))
    await drain(client.doPut(onePut()))
  })
})
