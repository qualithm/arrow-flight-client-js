/**
 * Integration tests for Flight operations: listFlights, getFlightInfo, getSchema.
 *
 * Requires a running Arrow Flight server with test fixtures.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest"

import {
  createFlightClient,
  decodeIpcSchema,
  type FlightClient,
  type FlightDescriptorInput
} from "../../client"
import { config, serverAvailable } from "./config"
import { FIXTURE_ROWS } from "./rows"

/** Convert path segments to a FlightDescriptor. */
function pathDescriptor(...path: string[]): FlightDescriptorInput {
  return { type: "path", path }
}

describe.skipIf(!serverAvailable)("Flight Operations Integration", () => {
  let client: FlightClient

  beforeAll(async () => {
    client = createFlightClient({
      url: config.url,
      auth: {
        type: "basic",
        credentials: config.credentials.admin
      }
    })
    await client.authenticate()
  })

  afterAll(() => {
    client.close()
  })

  describe("listFlights", () => {
    const pathsOf = async (expression = ""): Promise<string[]> => {
      const paths: string[] = []
      for await (const info of client.listFlights({
        expression: new TextEncoder().encode(expression)
      })) {
        // Each flight can be fetched: it has a ticket and a schema
        expect(info.endpoint).toHaveLength(1)
        expect(info.endpoint[0].ticket?.ticket.length).toBeGreaterThan(0)
        expect(info.schema.length).toBeGreaterThan(0)
        paths.push(info.flightDescriptor?.path.join("/") ?? "")
      }
      return paths
    }

    it("lists the fixtures", async () => {
      const fixtures = Object.values(config.flights).map((path) => path.join("/"))
      expect(await pathsOf()).toEqual(expect.arrayContaining(fixtures))
    })

    it("filters flights with criteria expression", async () => {
      expect(await pathsOf("integers")).toEqual(["test/integers"])
    })
  })

  describe("getFlightInfo", () => {
    it("gets flight info for test/integers", async () => {
      const descriptor = pathDescriptor(...config.flights.integers)
      const info = await client.getFlightInfo(descriptor)

      expect(info.flightDescriptor?.path).toEqual(config.flights.integers)
      expect(decodeIpcSchema(info.schema).fields.map((f) => f.name)).toEqual(["id", "value"])
      expect(info.totalRecords).toBe(BigInt(FIXTURE_ROWS))
    })

    it("gets flight info for test/strings", async () => {
      const descriptor = pathDescriptor(...config.flights.strings)
      const info = await client.getFlightInfo(descriptor)

      expect(info.totalRecords).toBe(100n)
    })

    it("gets flight info for test/empty", async () => {
      const descriptor = pathDescriptor(...config.flights.empty)
      const info = await client.getFlightInfo(descriptor)

      expect(Number(info.totalRecords)).toBe(0)
    })

    it("gets flight info for test/large", async () => {
      const descriptor = pathDescriptor(...config.flights.large)
      const info = await client.getFlightInfo(descriptor)

      expect(Number(info.totalRecords)).toBe(10000)
    })

    it("returns NOT_FOUND for non-existent flight", async () => {
      const descriptor = pathDescriptor("nonexistent", "flight")

      await expect(client.getFlightInfo(descriptor)).rejects.toThrow()
    })
  })

  describe("getSchema", () => {
    it("gets schema for test/integers", async () => {
      const descriptor = pathDescriptor(...config.flights.integers)
      const result = await client.getSchema(descriptor)

      expect(decodeIpcSchema(result.schema).fields.map((f) => f.name)).toEqual(["id", "value"])
    })

    it("schema matches getFlightInfo schema", async () => {
      const descriptor = pathDescriptor(...config.flights.strings)

      const info = await client.getFlightInfo(descriptor)
      const schemaResult = await client.getSchema(descriptor)

      // Both should return the same schema bytes
      expect(schemaResult.schema).toEqual(info.schema)
    })

    it("returns error for non-existent flight", async () => {
      const descriptor = pathDescriptor("does", "not", "exist")

      await expect(client.getSchema(descriptor)).rejects.toThrow()
    })
  })
})
