import * as http2 from "node:http2"
import type { AddressInfo } from "node:net"

import { create, fromBinary, toBinary } from "@bufbuild/protobuf"
import { timestampFromMs } from "@bufbuild/protobuf/wkt"
import { Code, ConnectError, type ConnectRouter } from "@connectrpc/connect"
import { connectNodeAdapter } from "@connectrpc/connect-node"
import { Int32, Table, vectorFromArray } from "apache-arrow"
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest"

import { FlightCancelledError, FlightError } from "../../../client/errors.js"
import { FlightClient } from "../../../client/flight-client.js"
import { FlightSqlClient } from "../../../client/flight-sql-client.js"
import { encodeTableToFlightData } from "../../../client/ipc.js"
import {
  type FlightEndpoint,
  FlightEndpointSchema,
  FlightInfoSchema,
  FlightService,
  RenewFlightEndpointRequestSchema
} from "../../../gen/arrow/flight/Flight_pb.js"

const RENEWED = 100

let endpoints: FlightEndpoint[] = []
/** Every call the server got, in order: `doGet` with its ticket, `renew` with the old one. */
let calls: string[] = []
let actions: string[] = []
/** What the renewal action does. */
let renewal: "renews" | "fails" | "answers nothing" = "renews"

const routes = (router: ConnectRouter): void => {
  router.service(FlightService, {
    getFlightInfo: () => create(FlightInfoSchema, { endpoint: endpoints }),
    async *listActions() {
      calls.push("listActions")
      yield* await Promise.resolve(actions.map((type) => ({ type, description: "" })))
    },
    async *doAction({ type, body }) {
      const { endpoint } = fromBinary(RenewFlightEndpointRequestSchema, body)
      const ticket = endpoint?.ticket?.ticket[0] ?? -1
      calls.push(`${type} ${String(ticket)}`)
      await Promise.resolve()
      if (renewal === "fails") {
        throw new ConnectError("gone", Code.NotFound)
      }
      if (renewal === "renews") {
        yield { body: toBinary(FlightEndpointSchema, expiring(ticket + RENEWED, 60_000)) }
      }
    },
    async *doGet({ ticket }) {
      calls.push(`doGet ${String(ticket[0])}`)
      yield* encodeTableToFlightData(new Table({ n: vectorFromArray([ticket[0]], new Int32()) }))
    }
  })
}

/** An endpoint that expires `ms` from now. */
function expiring(ticket: number, ms: number): FlightEndpoint {
  return create(FlightEndpointSchema, {
    ticket: { ticket: new Uint8Array([ticket]) },
    expirationTime: timestampFromMs(Date.now() + ms)
  })
}

let server: http2.Http2Server
let client: FlightClient

beforeAll(async () => {
  server = http2.createServer(connectNodeAdapter({ routes }))
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))
})

beforeEach(() => {
  endpoints = []
  calls = []
  actions = ["CancelFlightInfo", "RenewFlightEndpoint"]
  renewal = "renews"
  const { port } = server.address() as AddressInfo
  client = new FlightClient({ url: `http://127.0.0.1:${String(port)}` })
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

async function query(): Promise<unknown[]> {
  return [...((await new FlightSqlClient(client).query("SELECT 1")).getChild("n") ?? [])]
}

async function fetchOne(endpoint: FlightEndpoint, signal?: AbortSignal): Promise<void> {
  for await (const _ of client.fetchEndpoint(endpoint, { signal })) {
    // drain
  }
}

describe("an endpoint's expiration time", () => {
  it("renews each endpoint that has passed it or is about to, just before its fetch", async () => {
    endpoints = [expiring(1, 60_000), expiring(2, -1_000), expiring(3, 1_000)]
    expect(await query()).toEqual([1, 2 + RENEWED, 3 + RENEWED])
    expect(calls).toEqual([
      "doGet 1",
      "listActions",
      "RenewFlightEndpoint 2",
      "doGet 102",
      "RenewFlightEndpoint 3",
      "doGet 103"
    ])
  })

  it("reads endpoints in the server's order", async () => {
    endpoints = [3, 1, 2].map((ticket) => expiring(ticket, 60_000))
    expect(await query()).toEqual([3, 1, 2])
  })

  it("names the expiry when the server doesn't offer renewal", async () => {
    actions = ["CancelFlightInfo"]
    endpoints = [expiring(1, Date.parse("2026-01-02T03:04:05Z") - Date.now())]
    const failed = query()
    await expect(failed).rejects.toBeInstanceOf(FlightError)
    await expect(failed).rejects.toThrow(
      "endpoint expired at 2026-01-02T03:04:05.000Z and the server did not renew it"
    )
    expect(calls).toEqual(["listActions"])
  })

  it.each(["fails", "answers nothing"] as const)(
    "names the expiry when the renewal %s",
    async (outcome) => {
      renewal = outcome
      await expect(fetchOne(expiring(1, -1_000))).rejects.toThrow(/^endpoint expired at /)
    }
  )

  it("still fetches an endpoint with time left that can't be renewed", async () => {
    actions = []
    await fetchOne(expiring(1, 2_000))
    expect(calls).toEqual(["listActions", "doGet 1"])
  })

  it("is cancelled by the call's own signal while it renews", async () => {
    await expect(fetchOne(expiring(1, -1_000), AbortSignal.abort())).rejects.toBeInstanceOf(
      FlightCancelledError
    )
  })
})
