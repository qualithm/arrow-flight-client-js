import { execFile } from "node:child_process"
import * as http2 from "node:http2"
import { type AddressInfo, createServer, type Server, type Socket } from "node:net"
import { fileURLToPath } from "node:url"
import { promisify } from "node:util"

import { create } from "@bufbuild/protobuf"
import type { ConnectRouter } from "@connectrpc/connect"
import { connectNodeAdapter, Http2SessionManager } from "@connectrpc/connect-node"
import { afterEach, describe, expect, it, vi } from "vitest"

import { FlightCancelledError, FlightConnectionError, FlightError } from "../../../client/errors.js"
import { FlightClient } from "../../../client/flight-client.js"
import {
  type FlightData,
  FlightDataSchema,
  FlightInfoSchema,
  FlightService
} from "../../../gen/arrow/flight/Flight_pb.js"

const path = { type: "path" as const, path: ["test"] }
const ticket = { ticket: new Uint8Array([1]) }

let open = 0
let mostOpen = 0
let holdMs = 0
/** How many of the next streams the server refuses. */
let refusals = 0
let received = 0

function routes(router: ConnectRouter): void {
  router.service(FlightService, {
    async getFlightInfo() {
      await new Promise((resolve) => setTimeout(resolve, holdMs))
      return create(FlightInfoSchema)
    },
    async *doGet(_request, { signal }) {
      yield create(FlightDataSchema, { dataBody: new Uint8Array([1]) })
      await new Promise((resolve) => {
        signal.addEventListener("abort", resolve)
      })
    },
    // eslint-disable-next-line require-yield -- acknowledges nothing
    async *doPut(requests) {
      for await (const _ of requests) {
        // drain
      }
    }
  })
}

const servers: (http2.Http2Server | Server)[] = []
const sessions: http2.ServerHttp2Session[] = []
const clients: FlightClient[] = []

async function listen(server: http2.Http2Server | Server): Promise<string> {
  servers.push(server)
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", resolve)
  })
  return `http://127.0.0.1:${String((server.address() as AddressInfo).port)}`
}

async function serve(maxConcurrentStreams?: number): Promise<string> {
  const handler = connectNodeAdapter({ routes })
  const server = http2.createServer({ settings: { maxConcurrentStreams } })
  server.on("session", (session) => {
    sessions.push(session)
  })
  server.on("stream", (stream) => {
    received++
    open++
    mostOpen = Math.max(mostOpen, open)
    stream.on("close", () => {
      open--
    })
  })
  server.on("request", (request, response) => {
    if (refusals > 0) {
      refusals--
      request.stream.close(http2.constants.NGHTTP2_REFUSED_STREAM)
      return
    }
    handler(request, response)
  })
  return listen(server)
}

function connectTo(url: string): FlightClient {
  const client = new FlightClient({ url })
  clients.push(client)
  return client
}

afterEach(async () => {
  vi.restoreAllMocks()
  for (const client of clients.splice(0)) {
    client.close()
  }
  for (const session of sessions.splice(0)) {
    session.destroy()
  }
  await Promise.all(
    servers.splice(0).map(
      async (server) =>
        new Promise<void>((resolve) => {
          server.close(() => {
            resolve()
          })
        })
    )
  )
  open = 0
  mostOpen = 0
  holdMs = 0
  refusals = 0
  received = 0
})

async function drain(stream: AsyncIterable<unknown>): Promise<void> {
  for await (const _ of stream) {
    // drain
  }
}

describe("calls over the server's concurrent stream limit", () => {
  it("wait for a stream to close, from the first burst on", async () => {
    holdMs = 20
    const client = connectTo(await serve(10))
    const burst = async (): Promise<unknown> =>
      Promise.all(Array.from({ length: 50 }, async () => client.getFlightInfo(path)))

    await burst()
    await burst()

    expect(received).toBe(100)
    expect(mostOpen).toBeLessThanOrEqual(10)
    expect(mostOpen).toBeGreaterThan(5)
  })

  it("all run at once when the server sets no limit", async () => {
    holdMs = 100
    const client = connectTo(await serve())
    await Promise.all(Array.from({ length: 150 }, async () => client.getFlightInfo(path)))
    expect(mostOpen).toBeGreaterThan(100)
  })

  it("follow a limit the server changes", async () => {
    holdMs = 200
    const client = connectTo(await serve(10))
    await client.getFlightInfo(path)
    const acknowledged = new Promise<void>((resolve) => {
      sessions[0].settings({ maxConcurrentStreams: 2 }, () => {
        resolve()
      })
    })
    // A Deno server holds the frame back on an idle session until something else is sent
    await client.getFlightInfo(path)
    await acknowledged

    // Some runtimes queue streams over the limit too, so the server cannot tell who held them back
    const request = vi.spyOn(Http2SessionManager.prototype, "request")
    const calls = Array.from({ length: 10 }, async () => client.getFlightInfo(path))
    await vi.waitFor(() => {
      expect(open).toBe(2)
    })
    expect(request).toHaveBeenCalledTimes(2)
    await Promise.all(calls)
    expect(request).toHaveBeenCalledTimes(10)
    expect(mostOpen).toBe(2)
  })

  it("take the slot of a stream that is left, cancelled or finished", async () => {
    const client = connectTo(await serve(1))
    // A Node.js server counts a stream until its handler lets go of it
    const slotFree = async (): Promise<void> =>
      vi.waitFor(() => {
        expect(open).toBe(0)
      })

    for await (const _ of client.doGet(ticket)) {
      break
    }
    await slotFree()
    await client.getFlightInfo(path)

    await slotFree()
    const controller = new AbortController()
    await expect(
      (async () => {
        for await (const _ of client.doGet(ticket, { signal: controller.signal })) {
          controller.abort()
        }
      })()
    ).rejects.toBeInstanceOf(FlightCancelledError)
    await slotFree()
    await client.getFlightInfo(path)

    async function* upload(): AsyncGenerator<FlightData> {
      yield await Promise.resolve(create(FlightDataSchema))
    }
    await slotFree()
    await drain(client.doPut(upload()))
    await slotFree()
    await client.getFlightInfo(path)
    expect(mostOpen).toBe(1)
  })

  it("move to a new connection when the server retires this one", async () => {
    const client = connectTo(await serve(1))
    const stream = client.doGet(ticket)[Symbol.asyncIterator]()
    await stream.next()
    const waiting = client.getFlightInfo(path)
    sessions[0].goaway()
    await waiting
    expect(sessions).toHaveLength(2)
    await stream.return?.()
  })

  it("reject when the client closes while they wait", async () => {
    const client = connectTo(await serve(1))
    const stream = client.doGet(ticket)[Symbol.asyncIterator]()
    await stream.next()
    const waiting = client.getFlightInfo(path)
    client.close()
    await expect(waiting).rejects.toBeInstanceOf(FlightCancelledError)
  })

  // Bun 1.3's http2 never closes the stream here, so only the call's deadline ends it
  const streamOutlivesSession = "bun" in process.versions && process.versions.bun.startsWith("1.3.")

  it.skipIf(streamOutlivesSession)(
    "reject when the connection closes before the server's settings arrive",
    async () => {
      const accepted: Socket[] = []
      const server = createServer((socket) => {
        accepted.push(socket)
      })
      const request = vi.spyOn(Http2SessionManager.prototype, "request")
      const call = connectTo(await listen(server)).getFlightInfo(path)
      // Node.js calls the stream cancelled, Bun the connection lost
      const rejected = expect(call).rejects.toBeInstanceOf(FlightError)
      await vi.waitFor(() => {
        expect(request).toHaveBeenCalledTimes(1)
        expect(accepted).toHaveLength(1)
      })
      const opened = (await request.mock.results[0].value) as http2.ClientHttp2Stream
      // What Bun 1.3 reports for a connection whose settings never came. Reading a
      // limit off it threw from the close event, outside any call
      Object.defineProperty(opened.session, "remoteSettings", { value: null })
      for (const socket of accepted) {
        socket.destroy()
      }
      await rejected
    }
  )

  it("fail together when no connection opens", async () => {
    const url = await listen(createServer())
    const [server] = servers.splice(0)
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve()
      })
    })
    const client = connectTo(url)
    const results = await Promise.allSettled(
      Array.from({ length: 20 }, async () => client.getFlightInfo(path))
    )
    for (const result of results) {
      expect(result).toMatchObject({ reason: expect.any(FlightConnectionError) as unknown })
    }
  })
})

// Bun's http2 server resets a stream with NO_ERROR whatever code it is given, so
// these need the Node.js legs. The last block runs a Bun client against them.
const serverCannotRefuse = "bun" in process.versions

describe.skipIf(serverCannotRefuse)("a stream the server refuses", () => {
  it("is sent once more", async () => {
    const client = connectTo(await serve())
    refusals = 1
    await client.getFlightInfo(path)
    expect(received).toBe(2)

    refusals = 1
    for await (const _ of client.doGet(ticket)) {
      break
    }
    expect(received).toBe(4)
  })

  it("rejects as a connection error when it is refused again", async () => {
    const client = connectTo(await serve())
    refusals = 2
    await expect(client.getFlightInfo(path)).rejects.toBeInstanceOf(FlightConnectionError)
    expect(received).toBe(2)
  })

  it("is not sent again for an upload, whose input is spent", async () => {
    const client = connectTo(await serve())
    const opened = vi.fn()
    async function* upload(): AsyncGenerator<FlightData> {
      opened()
      yield await Promise.resolve(create(FlightDataSchema))
    }
    refusals = 1
    await expect(drain(client.doPut(upload()))).rejects.toBeInstanceOf(FlightConnectionError)
    expect(opened).toHaveBeenCalledTimes(1)
    expect(received).toBe(1)
  })
})

// On Node.js vitest's own client queues streams that Bun's refuses, so this one is a Bun process
describe("a client running on Bun", () => {
  async function callsFromBun(url: string, calls: number): Promise<void> {
    const source = fileURLToPath(new URL("../../../client/flight-client.ts", import.meta.url))
    const script = `
      import { FlightClient } from ${JSON.stringify(source)}
      const client = new FlightClient({ url: ${JSON.stringify(url)} })
      const call = () => client.getFlightInfo({ type: "path", path: ["test"] })
      await Promise.all(Array.from({ length: ${String(calls)} }, call))
      client.close()
    `
    await promisify(execFile)("bun", ["-e", script], { timeout: 20_000 })
  }

  it("keeps 50 concurrent calls within a limit of 10", async () => {
    holdMs = 20
    await callsFromBun(await serve(10), 50)
    expect(received).toBe(50)
    expect(mostOpen).toBeLessThanOrEqual(10)
  })

  it.skipIf(serverCannotRefuse)("sends a refused call once more", async () => {
    refusals = 1
    await callsFromBun(await serve(), 1)
    expect(received).toBe(2)
  })
})
