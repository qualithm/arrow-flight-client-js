import * as http2 from "node:http2"
import { type AddressInfo, createServer, type Server, type Socket } from "node:net"

import { create } from "@bufbuild/protobuf"
import type { ConnectRouter } from "@connectrpc/connect"
import { connectNodeAdapter } from "@connectrpc/connect-node"
import { afterAll, beforeAll, describe, expect, it } from "vitest"

import { FlightCancelledError, FlightTimeoutError } from "../../../client/errors.js"
import { FlightClient } from "../../../client/flight-client.js"
import { FlightSqlClient } from "../../../client/flight-sql-client.js"
import {
  type FlightData,
  FlightDataSchema,
  FlightService
} from "../../../gen/arrow/flight/Flight_pb.js"

const TIMEOUT_MS = 200
// Generous enough for a loaded CI runner, far below a hang
const MARGIN_MS = 2_000

async function rejection(operation: () => Promise<unknown>): Promise<unknown> {
  try {
    await operation()
  } catch (error) {
    return error
  }
  throw new Error("expected the operation to reject")
}

async function drain(stream: AsyncIterable<unknown>): Promise<void> {
  for await (const _ of stream) {
    // drain
  }
}

async function close(server: Server | http2.Http2Server): Promise<void> {
  await new Promise<void>((resolve) =>
    server.close(() => {
      resolve()
    })
  )
}

describe("deadlines against a server that accepts and never answers", () => {
  let server: Server
  const sockets = new Set<Socket>()
  let url: string

  beforeAll(async () => {
    server = createServer((socket) => {
      sockets.add(socket)
      socket.on("close", () => sockets.delete(socket))
    })
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))
    url = `http://127.0.0.1:${String((server.address() as AddressInfo).port)}`
  })

  afterAll(async () => {
    for (const socket of sockets) {
      socket.destroy()
    }
    await close(server)
  })

  async function expectTimeout(operation: () => Promise<unknown>): Promise<void> {
    const started = Date.now()
    const error = await rejection(operation)
    expect(FlightTimeoutError.isError(error)).toBe(true)
    expect(error).toMatchObject({ timeoutMs: TIMEOUT_MS })
    expect(Date.now() - started).toBeLessThan(TIMEOUT_MS + MARGIN_MS)
  }

  it("rejects getFlightInfo with FlightTimeoutError once timeoutMs elapses", async () => {
    const client = new FlightClient({ url, timeoutMs: TIMEOUT_MS })
    await expectTimeout(async () => client.getFlightInfo({ type: "path", path: ["test"] }))
  })

  it("rejects handshake with FlightTimeoutError once timeoutMs elapses", async () => {
    const client = new FlightClient({ url, timeoutMs: TIMEOUT_MS })
    await expectTimeout(async () => client.handshake(new Uint8Array([1])))
  })

  it("rejects a Flight SQL query with FlightTimeoutError once timeoutMs elapses", async () => {
    const client = new FlightSqlClient({ url, timeoutMs: TIMEOUT_MS })
    await expectTimeout(async () => client.query("SELECT 1"))
  })

  it("bounds a stream with a per-call timeoutMs", async () => {
    const client = new FlightClient({ url })
    await expectTimeout(async () =>
      drain(client.doGet({ ticket: new Uint8Array([1]) }, { timeoutMs: TIMEOUT_MS }))
    )
  })
})

describe("per-call signal on an in-flight stream", () => {
  let server: http2.Http2Server
  const sessions = new Set<http2.ServerHttp2Session>()
  let url: string
  let putReceived: () => void = () => undefined

  // DoGet sends one message and then never ends; DoPut reads its input and never answers.
  function routes(router: ConnectRouter): void {
    router.service(FlightService, {
      async *doGet() {
        yield create(FlightDataSchema, { dataBody: new Uint8Array([1]) })
        await new Promise<never>(() => undefined)
      },
      // eslint-disable-next-line require-yield -- never answers by design
      async *doPut(requests) {
        for await (const _ of requests) {
          putReceived()
        }
        await new Promise<never>(() => undefined)
      }
    })
  }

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
    for (const session of sessions) {
      session.destroy()
    }
    await close(server)
  })

  it("cancels an in-flight doGet", async () => {
    const client = new FlightClient({ url })
    const controller = new AbortController()
    const received: unknown[] = []

    const error = await rejection(async () => {
      for await (const data of client.doGet(
        { ticket: new Uint8Array([1]) },
        { signal: controller.signal }
      )) {
        received.push(data)
        controller.abort()
      }
    })

    expect(received).toHaveLength(1)
    expect(FlightCancelledError.isError(error)).toBe(true)
  })

  it("cancels an in-flight doPut", async () => {
    const client = new FlightClient({ url })
    const controller = new AbortController()

    const received = new Promise<void>((resolve) => {
      putReceived = resolve
    })

    async function* upload(): AsyncGenerator<FlightData> {
      yield create(FlightDataSchema, { dataBody: new Uint8Array([1]) })
      await new Promise<never>(() => undefined)
    }

    // Abort only once the server holds the stream and has read its first message
    void received.then(() => {
      controller.abort()
    })

    const error = await rejection(async () =>
      drain(client.doPut(upload(), { signal: controller.signal }))
    )

    expect(FlightCancelledError.isError(error)).toBe(true)
  })
})
