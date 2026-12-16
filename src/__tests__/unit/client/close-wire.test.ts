import * as http2 from "node:http2"
import type { AddressInfo } from "node:net"

import { create } from "@bufbuild/protobuf"
import type { ConnectRouter } from "@connectrpc/connect"
import { connectNodeAdapter } from "@connectrpc/connect-node"
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest"

import { FlightCancelledError } from "../../../client/errors.js"
import { FlightClient } from "../../../client/flight-client.js"
import { FlightSqlClient } from "../../../client/flight-sql-client.js"
import {
  type FlightData,
  FlightDataSchema,
  FlightInfoSchema,
  FlightService
} from "../../../gen/arrow/flight/Flight_pb.js"

const never = new Promise<never>(() => undefined)
const ticket = { ticket: new Uint8Array([1]) }
const descriptor = { type: "path" as const, path: ["test"] }

/** Resolved by GetFlightInfo once a call has reached the server. */
let infoReceived = vi.fn()
/** What GetFlightInfo waits on before it answers. */
let infoGate: Promise<void> = Promise.resolve()
const doGets = vi.fn()

function routes(router: ConnectRouter): void {
  router.service(FlightService, {
    async getFlightInfo() {
      infoReceived()
      await infoGate
      return create(FlightInfoSchema, { endpoint: [{ ticket }] })
    },
    async *doGet() {
      doGets()
      yield create(FlightDataSchema, { dataBody: new Uint8Array([1]) })
      await never
    },
    // eslint-disable-next-line require-yield -- never answers by design
    async *doPut(requests) {
      for await (const _ of requests) {
        // drain
      }
      await never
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

afterEach(async () => {
  // Every client in this file is closed, so the server must see its connection drop
  await vi.waitFor(() => {
    expect(sessions.size).toBe(0)
  })
  infoReceived = vi.fn()
  infoGate = Promise.resolve()
  doGets.mockClear()
})

afterAll(async () => {
  await new Promise<void>((resolve) =>
    server.close(() => {
      resolve()
    })
  )
})

async function rejection(promise: Promise<unknown>): Promise<unknown> {
  try {
    await promise
  } catch (error) {
    return error
  }
  throw new Error("expected a rejection")
}

async function drain(stream: AsyncIterable<unknown>, onItem?: () => void): Promise<void> {
  for await (const _ of stream) {
    onItem?.()
  }
}

describe("close()", () => {
  it("rejects a doGet that is being iterated", async () => {
    const client = new FlightClient({ url })
    const error = await rejection(
      drain(client.doGet(ticket), () => {
        client.close()
      })
    )
    expect(error).toBeInstanceOf(FlightCancelledError)
    expect(client.closed).toBe(true)
  })

  it("rejects a doPut that is waiting for an answer", async () => {
    const client = new FlightClient({ url })
    async function* upload(): AsyncGenerator<FlightData> {
      yield create(FlightDataSchema, { dataBody: new Uint8Array([1]) })
      client.close()
      await never
    }
    expect(await rejection(drain(client.doPut(upload())))).toBeInstanceOf(FlightCancelledError)
  })

  it("rejects a pending unary call that has no deadline", async () => {
    infoGate = never
    const client = new FlightClient({ url, timeoutMs: 0 })
    const call = rejection(client.getFlightInfo(descriptor))
    await vi.waitFor(() => {
      expect(infoReceived).toHaveBeenCalled()
    })
    client.close()
    expect(await call).toBeInstanceOf(FlightCancelledError)
  })

  it("rejects a Flight SQL query during GetFlightInfo, and starts no DoGet", async () => {
    let answer: () => void = () => undefined
    infoGate = new Promise((resolve) => {
      answer = resolve
    })
    const client = new FlightSqlClient({ url })
    const query = rejection(client.query("SELECT 1"))
    await vi.waitFor(() => {
      expect(infoReceived).toHaveBeenCalled()
    })
    client.close()
    expect(await query).toBeInstanceOf(FlightCancelledError)
    answer()
    expect(doGets).not.toHaveBeenCalled()
  })

  it("opens no connection for a call still resolving credentials", async () => {
    const opened = vi.fn()
    server.on("session", opened)
    let resolveAuth: () => void = () => undefined
    const client = new FlightClient({
      url,
      authProvider: async () =>
        new Promise((resolve) => {
          resolveAuth = () => {
            resolve({ type: "bearer", token: "t" })
          }
        })
    })
    const call = rejection(client.getFlightInfo(descriptor))
    client.close()
    resolveAuth()
    expect(await call).toBeInstanceOf(FlightCancelledError)
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(opened).not.toHaveBeenCalled()
    server.off("session", opened)
  })

  it("closes a connection that is still opening", async () => {
    const client = new FlightClient({ url })
    const call = rejection(client.getFlightInfo(descriptor))
    client.close()
    expect(await call).toBeInstanceOf(FlightCancelledError)
  })

  it("rejects later calls and can be called twice", async () => {
    const client = new FlightClient({ url })
    client.close()
    client.close()
    expect(await rejection(client.getFlightInfo(descriptor))).toBeInstanceOf(FlightCancelledError)
  })

  it("runs at the end of an await using scope", async () => {
    let flight: FlightClient
    let sql: FlightSqlClient
    {
      await using client = new FlightClient({ url })
      await using sqlClient = new FlightSqlClient({ url })
      await client.getFlightInfo(descriptor)
      flight = client
      sql = sqlClient
      expect(client.closed).toBe(false)
    }
    expect(flight.closed).toBe(true)
    expect(sql.closed).toBe(true)
  })
})
