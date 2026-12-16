import { execFile } from "node:child_process"
import * as http2 from "node:http2"
import type { AddressInfo } from "node:net"
import { fileURLToPath } from "node:url"
import { promisify } from "node:util"

import { create } from "@bufbuild/protobuf"
import type { ConnectRouter } from "@connectrpc/connect"
import { connectNodeAdapter } from "@connectrpc/connect-node"
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest"

import { FlightCancelledError } from "../../../client/errors.js"
import { FlightClient } from "../../../client/flight-client.js"
import {
  type FlightData,
  FlightDataSchema,
  FlightService,
  PutResultSchema
} from "../../../gen/arrow/flight/Flight_pb.js"

/** What the server saw of the upload's stream, in order. */
let events: string[] = []
let onData: () => void = () => undefined

function routes(router: ConnectRouter): void {
  router.service(FlightService, {
    async *doPut(requests) {
      for await (const { appMetadata } of requests) {
        events.push("data")
        onData()
        yield create(PutResultSchema, { appMetadata })
      }
    }
  })
}

let server: http2.Http2Server
let url: string
const clients: FlightClient[] = []

beforeAll(async () => {
  server = http2.createServer(connectNodeAdapter({ routes }))
  server.on("stream", (stream) => {
    stream.on("end", () => events.push("end"))
    stream.on("aborted", () => events.push("aborted"))
    stream.on("close", () => events.push(`closed ${String(stream.rstCode)}`))
  })
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))
  url = `http://127.0.0.1:${String((server.address() as AddressInfo).port)}`
})

beforeEach(() => {
  events = []
  onData = () => undefined
})

afterAll(async () => {
  for (const client of clients) {
    client.close()
  }
  await new Promise<void>((resolve) =>
    server.close(() => {
      resolve()
    })
  )
})

function newClient(): FlightClient {
  const client = new FlightClient({ url })
  clients.push(client)
  return client
}

const message = (id: number): FlightData =>
  create(FlightDataSchema, { appMetadata: new Uint8Array([id]), dataBody: new Uint8Array(100) })

async function collect(
  client: FlightClient,
  data: AsyncIterable<FlightData>,
  signal?: AbortSignal
): Promise<number[]> {
  const results: number[] = []
  for await (const { appMetadata } of client.doPut(data, { signal })) {
    results.push(appMetadata[0])
  }
  return results
}

/** Asserts the server saw data and then the stream aborted, never a clean end before it. */
async function expectNoCleanEnd(): Promise<void> {
  await vi.waitFor(() => {
    expect(events.at(-1)).toMatch(/^closed/)
  })
  expect(events).toContain("data")
  expect(events).toContain("aborted")
  const end = events.indexOf("end")
  if (end !== -1) {
    expect(events.indexOf("aborted")).toBeLessThan(end)
  }
  expect(events.at(-1)).toBe(`closed ${String(http2.constants.NGHTTP2_CANCEL)}`)
}

describe("an upload that does not finish", () => {
  const received = async (): Promise<void> =>
    new Promise((resolve) => {
      onData = resolve
    })

  it("is reset without an end when its input throws, and rejects with the input's error", async () => {
    const failure = new Error("cursor closed")
    async function* input(): AsyncGenerator<FlightData> {
      const arrived = received()
      yield message(1)
      await arrived
      throw failure
    }
    await expect(collect(newClient(), input())).rejects.toBe(failure)
    await expectNoCleanEnd()
  })

  it("is reset without an end when its signal aborts, and closes its input", async () => {
    const controller = new AbortController()
    let closed = false
    async function* input(): AsyncGenerator<FlightData> {
      try {
        const arrived = received()
        yield message(1)
        await arrived
        controller.abort()
        yield message(2)
        yield message(3)
      } finally {
        closed = true
      }
    }
    await expect(collect(newClient(), input(), controller.signal)).rejects.toBeInstanceOf(
      FlightCancelledError
    )
    await expectNoCleanEnd()
    await vi.waitFor(() => {
      expect(closed).toBe(true)
    })
  })

  it("is reset without an end when the client closes", async () => {
    const client = newClient()
    async function* input(): AsyncGenerator<FlightData> {
      const arrived = received()
      yield message(1)
      await arrived
      client.close()
      await new Promise<never>(() => undefined)
    }
    await expect(collect(client, input())).rejects.toBeInstanceOf(FlightCancelledError)
    await vi.waitFor(() => {
      expect(events.at(-1)).toMatch(/^closed/)
    })
    expect(events.find((event) => event === "end" || event === "aborted")).toBe("aborted")
  })

  it("is reset without an end by a client running on Bun", async () => {
    const source = fileURLToPath(new URL("../../../client/flight-client.ts", import.meta.url))
    const script = `
      import { FlightClient } from ${JSON.stringify(source)}
      const client = new FlightClient({ url: ${JSON.stringify(url)} })
      async function* input() {
        yield { dataHeader: new Uint8Array(), appMetadata: new Uint8Array([1]), dataBody: new Uint8Array(100) }
        await new Promise((resolve) => setTimeout(resolve, 100))
        throw new Error("cursor closed")
      }
      try {
        for await (const _ of client.doPut(input())) {}
      } catch (error) {
        console.log(error.message)
      }
      await new Promise((resolve) => setTimeout(resolve, 100))
      client.close()
    `
    const { stdout } = await promisify(execFile)("bun", ["-e", script], { timeout: 20_000 })
    expect(stdout.trim()).toBe("cursor closed")
    await expectNoCleanEnd()
  })
})

describe("an upload that finishes", () => {
  it("ends cleanly and yields every result", async () => {
    async function* input(): AsyncGenerator<FlightData> {
      for (const id of [1, 2, 3]) {
        yield await Promise.resolve(message(id))
      }
    }
    expect(await collect(newClient(), input())).toEqual([1, 2, 3])
    await vi.waitFor(() => {
      expect(events.at(-1)).toBe(`closed ${String(http2.constants.NGHTTP2_NO_ERROR)}`)
    })
    expect(events).toContain("end")
    expect(events).not.toContain("aborted")
  })
})
