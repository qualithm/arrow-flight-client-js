/**
 * Integration tests for Flight SQL update operations.
 *
 * Requires a running Arrow Flight SQL server.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest"

import { createFlightSqlClient, FlightPermissionError, type FlightSqlClient } from "../../client"
import { config, serverAvailable } from "./config"
import { newId, removeAddedRows, valuesOf } from "./rows"

describe.skipIf(!serverAvailable)("Update Integration", () => {
  let client: FlightSqlClient

  beforeAll(async () => {
    client = createFlightSqlClient({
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

  afterEach(async () => {
    await removeAddedRows(client)
  })

  describe("executeUpdate", () => {
    it("inserts, updates and deletes one row", async () => {
      const id = newId()
      const key = String(id)

      const inserted = await client.executeUpdate(
        `INSERT INTO ${config.tables.integers} (id, value) VALUES (${key}, 1)`
      )
      expect(inserted.recordCount).toBe(1n)
      expect(await valuesOf(client, id)).toEqual([1n])

      const updated = await client.executeUpdate(
        `UPDATE ${config.tables.integers} SET value = 42 WHERE id = ${key}`
      )
      expect(updated.recordCount).toBe(1n)
      expect(await valuesOf(client, id)).toEqual([42n])

      const deleted = await client.executeUpdate(
        `DELETE FROM ${config.tables.integers} WHERE id = ${key}`
      )
      expect(deleted.recordCount).toBe(1n)
      expect(await valuesOf(client, id)).toEqual([])
    })

    it("counts no rows for an update that matches none", async () => {
      const result = await client.executeUpdate(
        `UPDATE ${config.tables.integers} SET value = 42 WHERE id = ${String(newId())}`
      )
      expect(result.recordCount).toBe(0n)
    })

    it("returns error for invalid SQL", async () => {
      await expect(client.executeUpdate("INVALID UPDATE")).rejects.toThrow()
    })
  })

  describe("read-only user cannot update", () => {
    let readerClient: FlightSqlClient

    beforeAll(async () => {
      readerClient = createFlightSqlClient({
        url: config.url,
        auth: {
          type: "basic",
          credentials: config.credentials.reader
        }
      })
      await readerClient.authenticate()
    })

    afterAll(() => {
      readerClient.close()
    })

    it("rejects INSERT with permission error", async () => {
      const id = newId()
      await expect(
        readerClient.executeUpdate(
          `INSERT INTO ${config.tables.integers} (id, value) VALUES (${String(id)}, 1)`
        )
      ).rejects.toBeInstanceOf(FlightPermissionError)
      expect(await valuesOf(client, id)).toEqual([])
    })
  })
})
