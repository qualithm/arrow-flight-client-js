import * as http2 from "node:http2"
import type { AddressInfo } from "node:net"

import { create } from "@bufbuild/protobuf"
import type { ConnectRouter } from "@connectrpc/connect"
import { connectNodeAdapter } from "@connectrpc/connect-node"
import { Table, Utf8, vectorFromArray } from "apache-arrow"
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest"

import { FlightCancelledError } from "../../../client/errors.js"
import { type CatalogReadOptions, FlightSqlClient } from "../../../client/flight-sql-client.js"
import { encodeTableToFlightData } from "../../../client/ipc.js"
import { FlightInfoSchema, FlightService } from "../../../gen/arrow/flight/Flight_pb.js"

/** The call the server never answers, while it holds one. */
let held: "getFlightInfo" | "doGet" | undefined
/** Called once a call is held. */
let onHeld: () => void = () => undefined
/** Server-side calls whose signal fired. */
let cancelled: string[] = []

async function hold(name: typeof held, signal: AbortSignal): Promise<void> {
  if (held !== name) {
    return
  }
  // Only the first read is held, so another on the same client is answered.
  held = undefined
  onHeld()
  await new Promise<void>((resolve) => {
    signal.addEventListener("abort", () => {
      cancelled.push(String(name))
      resolve()
    })
  })
}

const routes = (router: ConnectRouter): void => {
  router.service(FlightService, {
    async getFlightInfo(_request, { signal }) {
      await hold("getFlightInfo", signal)
      return create(FlightInfoSchema, { endpoint: [{ ticket: { ticket: new Uint8Array([1]) } }] })
    },
    async *doGet(_request, { signal }) {
      await hold("doGet", signal)
      yield* encodeTableToFlightData(new Table({ name: vectorFromArray(["a"], new Utf8()) }))
    }
  })
}

let server: http2.Http2Server
let client: FlightSqlClient

beforeAll(async () => {
  server = http2.createServer(connectNodeAdapter({ routes }))
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))
})

beforeEach(() => {
  cancelled = []
  const { port } = server.address() as AddressInfo
  client = new FlightSqlClient({ url: `http://127.0.0.1:${String(port)}` })
})

afterEach(() => {
  client.close()
})

afterAll(async () => {
  await new Promise<void>((resolve) => {
    server.close(() => {
      resolve()
    })
  })
})

const READS: [string, (options: CatalogReadOptions) => Promise<Table>][] = [
  ["getCatalogs", async (options) => client.getCatalogs(options)],
  ["getDbSchemas", async (options) => client.getDbSchemas({ catalog: "c", ...options })],
  ["getTables", async (options) => client.getTables({ includeSchema: true, ...options })],
  ["getTableTypes", async (options) => client.getTableTypes(options)],
  ["getPrimaryKeys", async (options) => client.getPrimaryKeys("t", options)]
]

describe.each(READS)("%s", (_name, read) => {
  it.each(["getFlightInfo", "doGet"] as const)(
    "is cancelled alone by its signal while it waits on %s",
    async (call) => {
      const controller = new AbortController()
      const waiting = new Promise<void>((resolve) => {
        onHeld = resolve
      })
      held = call
      const abandoned = read({ signal: controller.signal })
      const settled = expect(abandoned).rejects.toBeInstanceOf(FlightCancelledError)
      await waiting
      const other = read({})
      controller.abort()
      await settled
      expect((await other).numRows).toBe(1)
      await expect.poll(() => cancelled).toEqual([call])
    }
  )
})
