/**
 * Integration tests for Flight actions: doAction, listActions.
 *
 * Requires a running Arrow Flight server.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest"

import { createFlightClient, type FlightClient } from "../../client"
import type { Result } from "../../gen/arrow/flight/Flight_pb"
import { config, serverAvailable } from "./config"

describe.skipIf(!serverAvailable)("Actions Integration", () => {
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

  describe("listActions", () => {
    it("lists the server's actions with their descriptions", async () => {
      const descriptions = new Map<string, string>()
      for await (const { type, description } of client.listActions()) {
        descriptions.set(type, description)
      }
      expect([...descriptions.keys()]).toEqual(expect.arrayContaining(["healthcheck", "echo"]))
      expect(descriptions.get("healthcheck")).not.toBe("")
    })
  })

  describe("doAction", () => {
    it("executes healthcheck action", async () => {
      const results: Result[] = []

      for await (const result of client.doAction({
        type: "healthcheck",
        body: new Uint8Array()
      })) {
        results.push(result)
      }

      expect(results.length).toBe(1)

      // Parse the JSON response
      const body = JSON.parse(new TextDecoder().decode(results[0].body)) as { status: string }
      expect(body.status).toBe("ok")
    })

    it("executes echo action", async () => {
      const testPayload = new TextEncoder().encode("Hello, Flight!")
      const results: Result[] = []

      for await (const result of client.doAction({
        type: "echo",
        body: testPayload
      })) {
        results.push(result)
      }

      expect(results.length).toBe(1)
      // Echo should return the same bytes
      expect(new Uint8Array(results[0].body)).toEqual(testPayload)
    })

    it("error action returns error", async () => {
      await expect(
        (async () => {
          for await (const _ of client.doAction({
            type: "error",
            body: new Uint8Array()
          })) {
            // Should not reach here
          }
        })()
      ).rejects.toThrow()
    })

    it("returns error for unknown action", async () => {
      await expect(
        (async () => {
          for await (const _ of client.doAction({
            type: "unknown-action-that-does-not-exist",
            body: new Uint8Array()
          })) {
            // Should not reach here
          }
        })()
      ).rejects.toThrow()
    })
  })
})
