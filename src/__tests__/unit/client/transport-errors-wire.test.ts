import { type AddressInfo, createServer } from "node:net"

import { ConnectError } from "@connectrpc/connect"
import { beforeAll, describe, expect, it } from "vitest"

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

function expectConnectionError(error: unknown): void {
  expect(FlightConnectionError.isError(error)).toBe(true)
  expect(error).toMatchObject({ url })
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
