/**
 * Integration tests for Flight SQL prepared statements.
 *
 * Requires a running Arrow Flight SQL server.
 */
import { type RecordBatch, tableFromArrays } from "apache-arrow"
import { afterAll, beforeAll, describe, expect, it } from "vitest"

import {
  createFlightSqlClient,
  decodeIpcSchema,
  type FlightSqlClient,
  type PreparedStatement
} from "../../client"
import { config, serverAvailable } from "./config"
import { FIXTURE_ROWS, newId, removeAddedRows, valuesOf } from "./rows"

describe.skipIf(!serverAvailable)("Prepared Statements Integration", () => {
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

  afterAll(async () => {
    await removeAddedRows(client)
    client.close()
  })

  describe("prepare", () => {
    it("creates a prepared statement for SELECT query", async () => {
      const prepared = await client.prepare(`SELECT * FROM ${config.tables.integers}`)

      expect(prepared.handle.length).toBeGreaterThan(0)
      // Dataset schema should be provided for queries
      expect(prepared.datasetSchema.length).toBeGreaterThan(0)

      // Clean up
      await client.closePreparedStatement(prepared)
    })

    it("creates a prepared statement for UPDATE query", async () => {
      const prepared = await client.prepare(
        `UPDATE ${config.tables.integers} SET value = 42 WHERE id = ?`
      )

      expect(prepared.handle.length).toBeGreaterThan(0)

      // Clean up
      await client.closePreparedStatement(prepared)
    })

    it("creates a prepared statement with parameters", async () => {
      const prepared = await client.prepare(`SELECT * FROM ${config.tables.integers} WHERE id = ?`)

      expect(prepared.handle.length).toBeGreaterThan(0)
      expect(decodeIpcSchema(prepared.parameterSchema).fields.map((f) => String(f.type))).toEqual([
        "Int64"
      ])

      // Clean up
      await client.closePreparedStatement(prepared)
    })

    it("rejects invalid SQL", async () => {
      await expect(client.prepare("INVALID SQL")).rejects.toThrow()
    })
  })

  describe("executePrepared", () => {
    let prepared: PreparedStatement

    beforeAll(async () => {
      prepared = await client.prepare(`SELECT * FROM ${config.tables.integers}`)
    })

    afterAll(async () => {
      await client.closePreparedStatement(prepared)
    })

    it("executes a prepared query", async () => {
      const table = await client.executePrepared(prepared)

      expect(table.numRows).toBe(FIXTURE_ROWS)
    })

    it("can execute multiple times", async () => {
      // Execute first time
      const table1 = await client.executePrepared(prepared)

      // Execute second time
      const table2 = await client.executePrepared(prepared)

      // Both executions should return the same results
      expect(table1.numRows).toBe(FIXTURE_ROWS)
      expect(table2.numRows).toBe(table1.numRows)
    })
  })

  describe("executePrepared with parameters", () => {
    const valuesFor = async (
      prepared: PreparedStatement,
      parameters: RecordBatch[]
    ): Promise<unknown[]> => {
      const rows = await client.executePrepared(prepared, parameters)
      return [...(rows.getChild("value") ?? [])]
    }

    it("returns only the rows the parameters select, for each binding", async () => {
      const prepared = await client.prepare(
        `SELECT value FROM ${config.tables.integers} WHERE id = ?`
      )

      // Plain numbers, which Arrow makes doubles of, for a 64-bit integer parameter
      expect(await valuesFor(prepared, tableFromArrays({ id: [7] }).batches)).toEqual([70n])
      expect(await valuesFor(prepared, tableFromArrays({ id: [12] }).batches)).toEqual([120n])
      expect(await valuesFor(prepared, tableFromArrays({ id: [-1] }).batches)).toEqual([])

      await client.closePreparedStatement(prepared)
    })

    it("binds a string", async () => {
      const prepared = await client.prepare(
        `SELECT id AS value FROM ${config.tables.strings} WHERE name = ?`
      )
      expect(await valuesFor(prepared, tableFromArrays({ name: ["item_7"] }).batches)).toEqual([7n])
      await client.closePreparedStatement(prepared)
    })
  })

  describe("executePreparedUpdate", () => {
    it("runs the statement once", async () => {
      const id = newId()
      const prepared = await client.prepare(
        `INSERT INTO ${config.tables.integers} (id, value) VALUES (${String(id)}, 1)`
      )

      const result = await client.executePreparedUpdate(prepared)
      await client.closePreparedStatement(prepared)

      expect(result.recordCount).toBe(1n)
      expect(await valuesOf(client, id)).toEqual([1n])
    })

    it("runs the statement for each row of parameters", async () => {
      const [first, second, untouched] = [newId(), newId(), newId()]
      const insert = await client.prepare(
        `INSERT INTO ${config.tables.integers} (id, value) VALUES (?, ?)`
      )
      const inserted = await client.executePreparedUpdate(
        insert,
        tableFromArrays({
          id: BigInt64Array.from([first, second, untouched]),
          value: BigInt64Array.from([1n, 2n, 3n])
        }).batches
      )
      await client.closePreparedStatement(insert)
      expect(inserted.recordCount).toBe(3n)

      const update = await client.prepare(
        `UPDATE ${config.tables.integers} SET value = 42 WHERE id = ?`
      )
      const updated = await client.executePreparedUpdate(
        update,
        tableFromArrays({ id: BigInt64Array.from([first, second]) }).batches
      )
      await client.closePreparedStatement(update)

      expect(updated.recordCount).toBe(2n)
      expect(await valuesOf(client, first)).toEqual([42n])
      expect(await valuesOf(client, second)).toEqual([42n])
      expect(await valuesOf(client, untouched)).toEqual([3n])
    })
  })

  describe("closePreparedStatement", () => {
    it("closes a prepared statement", async () => {
      const prepared = await client.prepare(`SELECT * FROM ${config.tables.integers}`)

      // Should not throw
      await client.closePreparedStatement(prepared)

      // Attempting to use closed handle should fail
      await expect(client.executePrepared(prepared)).rejects.toThrow()
    })
  })
})
