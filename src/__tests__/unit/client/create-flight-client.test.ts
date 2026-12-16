import { describe, expect, it } from "vitest"

import { createFlightClient } from "../../../client/create-flight-client.js"
import { FlightClient } from "../../../client/flight-client.js"

describe("createFlightClient", () => {
  it("creates a FlightClient instance", () => {
    const client = createFlightClient({ url: "https://flight.example.com:8815" })

    expect(client).toBeInstanceOf(FlightClient)
  })

  it("passes options to FlightClient", () => {
    const client = createFlightClient({
      url: "https://flight.example.com:8815",
      headers: { Authorization: "Bearer token" },
      timeoutMs: 45000
    })

    expect(client.url).toBe("https://flight.example.com:8815")
  })

  it("returns a new instance each time", () => {
    const options = { url: "https://flight.example.com:8815" }

    const client1 = createFlightClient(options)
    const client2 = createFlightClient(options)

    expect(client1).not.toBe(client2)
  })

  it("client can be closed after creation", () => {
    const client = createFlightClient({ url: "https://example.com" })

    expect(client.closed).toBe(false)
    client.close()
    expect(client.closed).toBe(true)
  })
})
