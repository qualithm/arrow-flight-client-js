import { execFile } from "node:child_process"
import { mkdtemp, rm, writeFile } from "node:fs/promises"
import * as http2 from "node:http2"
import type { AddressInfo } from "node:net"
import { join } from "node:path"
import { fileURLToPath } from "node:url"
import { promisify } from "node:util"

import { create } from "@bufbuild/protobuf"
import { Code, ConnectError, type ConnectRouter } from "@connectrpc/connect"
import { connectNodeAdapter } from "@connectrpc/connect-node"
import { build } from "vite"
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest"

import { FlightDecodeError } from "../../../client/errors.js"
import { FlightClient } from "../../../client/flight-client.js"
import { FlightSqlClient } from "../../../client/flight-sql-client.js"
import { decodeFlightDataStream } from "../../../client/ipc.js"
import {
  ActionTypeSchema,
  type FlightData,
  FlightDataSchema,
  FlightInfoSchema,
  FlightService,
  PutResultSchema,
  ResultSchema
} from "../../../gen/arrow/flight/Flight_pb.js"
import { createIntegerTable, tableToFlightData } from "../../../testing/index.js"

const CANCEL = http2.constants.NGHTTP2_CANCEL
const NO_ERROR = http2.constants.NGHTTP2_NO_ERROR

const FINITE = { ticket: new Uint8Array([0]) }
const ENDLESS = { ticket: new Uint8Array([1]) }
const ENDLESS_ROWS = { ticket: new Uint8Array([2]) }

/** Yields `item` until the call is cancelled. */
async function* endless<T>(item: T, signal: AbortSignal): AsyncGenerator<T> {
  while (!signal.aborted) {
    yield item
    await new Promise((resolve) => setTimeout(resolve, 1))
  }
}

let rejectOnce = false
let queryTicket = ENDLESS
/** The record batches the server has sent for ENDLESS_ROWS. */
let batchesSent = 0

function routes(router: ConnectRouter): void {
  router.service(FlightService, {
    getFlightInfo: () => create(FlightInfoSchema, { endpoint: [{ ticket: queryTicket }] }),
    listFlights: (_request, { signal }) => endless(create(FlightInfoSchema), signal),
    listActions: (_request, { signal }) => endless(create(ActionTypeSchema), signal),
    doAction: (_request, { signal }) => endless(create(ResultSchema), signal),
    async *doGet({ ticket }, { signal }) {
      if (rejectOnce) {
        rejectOnce = false
        throw new ConnectError("expired", Code.Unauthenticated)
      }
      if (ticket[0] === ENDLESS_ROWS.ticket[0]) {
        const [schema, batch] = await tableToFlightData(createIntegerTable(3))
        yield schema
        for await (const message of endless(batch, signal)) {
          batchesSent++
          yield message
        }
        return
      }
      // Not valid Arrow IPC, so a decoder fails on the first message
      const message = create(FlightDataSchema, { dataHeader: new Uint8Array(16).fill(0xee) })
      if (ticket[0] === FINITE.ticket[0]) {
        yield message
        return
      }
      yield* endless(message, signal)
    },
    doPut: (_requests, { signal }) => endless(create(PutResultSchema), signal)
  })
}

let server: http2.Http2Server
let url: string
let client: FlightClient
/** The reset code each server stream closed with, by method name. */
const closed: [method: string, rstCode: number][] = []

beforeAll(async () => {
  server = http2.createServer(connectNodeAdapter({ routes }))
  server.on("stream", (stream, headers) => {
    stream.on("close", () => {
      closed.push([String(headers[":path"]).split("/").at(-1) ?? "", stream.rstCode])
    })
  })
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))
  url = `http://127.0.0.1:${String((server.address() as AddressInfo).port)}`
  client = new FlightClient({ url })
})

afterEach(() => {
  closed.length = 0
  queryTicket = ENDLESS
  batchesSent = 0
})

afterAll(async () => {
  client.close()
  await new Promise<void>((resolve) =>
    server.close(() => {
      resolve()
    })
  )
})

async function expectClosed(...expected: [string, number][]): Promise<void> {
  await vi.waitFor(() => {
    expect(closed).toEqual(expected)
  })
}

async function* oneUpload(): AsyncGenerator<FlightData> {
  yield await Promise.resolve(create(FlightDataSchema))
}

describe("leaving a stream before its end", () => {
  const streams: [string, () => AsyncIterable<unknown>][] = [
    ["DoGet", () => client.doGet(ENDLESS)],
    ["ListFlights", () => client.listFlights()],
    ["ListActions", () => client.listActions()],
    ["DoAction", () => client.doAction({ type: "x" })],
    ["DoPut", () => client.doPut(oneUpload())]
  ]

  it.each(streams)("cancels %s on break", async (method, open) => {
    for await (const _ of open()) {
      break
    }
    await expectClosed([method, CANCEL])
  })

  it.each(streams)("cancels %s on return", async (method, open) => {
    async function first(): Promise<unknown> {
      for await (const item of open()) {
        return item
      }
      return undefined
    }
    expect(await first()).toBeDefined()
    await expectClosed([method, CANCEL])
  })

  it.each(streams)("cancels %s when the loop body throws", async (method, open) => {
    const failure = new Error("consumer failed")
    await expect(
      (async () => {
        for await (const _ of open()) {
          throw failure
        }
      })()
    ).rejects.toBe(failure)
    await expectClosed([method, CANCEL])
  })

  it("cancels the call when decoding its messages fails", async () => {
    await expect(decodeFlightDataStream(client.doGet(ENDLESS)).next()).rejects.toBeInstanceOf(
      FlightDecodeError
    )
    await expectClosed(["DoGet", CANCEL])
  })

  it("yields a query's first batch before its result ends, and cancels it on break", async () => {
    queryTicket = ENDLESS_ROWS
    const rows: number[] = []
    for await (const batch of new FlightSqlClient(client).queryBatches("SELECT 1")) {
      rows.push(batch.numRows)
      break
    }
    expect(rows).toEqual([3])
    await expectClosed(["GetFlightInfo", NO_ERROR], ["DoGet", CANCEL])

    const sent = batchesSent
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(batchesSent).toBe(sent)
  })

  it("cancels a Flight SQL query when decoding its result fails", async () => {
    const sql = new FlightSqlClient(client)
    await expect(sql.query("SELECT 1")).rejects.toBeInstanceOf(FlightDecodeError)
    await expectClosed(["GetFlightInfo", NO_ERROR], ["DoGet", CANCEL])
  })

  it("resets nothing when the stream ends by itself", async () => {
    for await (const _ of client.doGet(FINITE)) {
      // drain
    }
    await expectClosed(["DoGet", NO_ERROR])
  })

  it("cancels the retried call after a credential refresh", async () => {
    rejectOnce = true
    const authed = new FlightClient({ url, authProvider: () => ({ type: "bearer", token: "t" }) })
    for await (const _ of authed.doGet(ENDLESS)) {
      break
    }
    await expectClosed(["DoGet", NO_ERROR], ["DoGet", CANCEL])
    authed.close()
  })
})

describe("a process that leaves several streams early", () => {
  const root = fileURLToPath(new URL("../../../../", import.meta.url))
  let dir: string

  // Bundled, since Node.js can't run the sources themselves
  beforeAll(async () => {
    dir = await mkdtemp(join(root, "node_modules", ".leave-stream-"))
    await build({
      root,
      configFile: false,
      logLevel: "silent",
      build: {
        ssr: join(root, "src/client/flight-client.ts"),
        outDir: dir,
        rollupOptions: { output: { entryFileNames: "client.mjs" } }
      }
    })
    await writeFile(
      join(dir, "main.mjs"),
      `import { FlightClient } from "./client.mjs"
const [url, close] = process.argv.slice(2)
const client = new FlightClient({ url })
for (let i = 0; i < 5; i++) {
  for await (const _ of client.doGet({ ticket: new Uint8Array([1]) })) break
}
if (close === "close") client.close()
`
    )
  })

  afterAll(async () => {
    await rm(dir, { recursive: true, force: true })
  })

  it.each(["close", "leave open"])("exits by itself (%s the client)", async (close) => {
    await promisify(execFile)("node", [join(dir, "main.mjs"), url, close], { timeout: 10_000 })
  })
})
