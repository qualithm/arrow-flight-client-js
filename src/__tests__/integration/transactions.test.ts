/**
 * Integration tests for Flight SQL transactions.
 *
 * Requires a running Arrow Flight SQL server. The suite is skipped on one that
 * does not support transactions, where only the refusal is checked.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest"

import {
  createFlightSqlClient,
  FlightServerError,
  type FlightSqlClient,
  FlightStatusCode,
  type Transaction
} from "../../client"
import { config, serverAvailable } from "./config"
import { newId, removeAddedRows, valuesOf } from "./rows"

/** The error the server refuses to begin a transaction with, if it does. */
async function transactionRefusal(): Promise<unknown> {
  const client = createFlightSqlClient({
    url: config.url,
    auth: { type: "basic", credentials: config.credentials.admin }
  })
  try {
    await client.authenticate()
    await client.rollback(await client.beginTransaction())
    return undefined
  } catch (error) {
    return error
  } finally {
    client.close()
  }
}

const refusal = serverAvailable ? await transactionRefusal() : undefined
const unsupported =
  refusal instanceof FlightServerError && refusal.code === FlightStatusCode.Unimplemented

describe.skipIf(!serverAvailable || !unsupported)("Transactions on a server without them", () => {
  it("surfaces the refusal with its message", () => {
    expect((refusal as FlightServerError).message).toContain("transactions are not supported")
  })
})

describe.skipIf(!serverAvailable || unsupported)("Transactions Integration", () => {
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

  describe("beginTransaction", () => {
    let transaction: Transaction | null = null

    afterEach(async () => {
      // Clean up any open transaction
      if (transaction !== null) {
        try {
          await client.rollback(transaction)
        } catch {
          // Ignore errors during cleanup
        }
        transaction = null
      }
    })

    it("begins a transaction", async () => {
      transaction = await client.beginTransaction()

      expect(transaction.id.length).toBeGreaterThan(0)
    })

    it("begins multiple transactions", async () => {
      const transaction1 = await client.beginTransaction()
      const transaction2 = await client.beginTransaction()

      // Transaction IDs should be unique
      expect(transaction1.id.toString()).not.toBe(transaction2.id.toString())

      // Clean up both
      await client.rollback(transaction1)
      await client.rollback(transaction2)
    })
  })

  describe("commit and rollback", () => {
    it("commits a transaction", async () => {
      const transaction = await client.beginTransaction()

      // Commit should succeed (even without executing anything)
      await client.commit(transaction)
    })

    it("rolls back a transaction", async () => {
      const transaction = await client.beginTransaction()

      // Rollback should succeed (even without executing anything)
      await client.rollback(transaction)
    })

    it("keeps the updates of a transaction it commits", async () => {
      const id = newId()
      const transaction = await client.beginTransaction()

      const inserted = await client.executeUpdate(
        `INSERT INTO ${config.tables.integers} (id, value) VALUES (${String(id)}, 1)`,
        { transactionId: transaction.id }
      )
      expect(inserted.recordCount).toBe(1n)
      const updated = await client.executeUpdate(
        `UPDATE ${config.tables.integers} SET value = 42 WHERE id = ${String(id)}`,
        { transactionId: transaction.id }
      )
      expect(updated.recordCount).toBe(1n)
      await client.commit(transaction)

      expect(await valuesOf(client, id)).toEqual([42n])
    })

    it("discards the updates of a transaction it rolls back", async () => {
      // A row of its own, so that a rollback that commits costs no fixture
      const id = newId()
      await client.executeUpdate(
        `INSERT INTO ${config.tables.integers} (id, value) VALUES (${String(id)}, 1)`
      )
      const transaction = await client.beginTransaction()

      const deleted = await client.executeUpdate(
        `DELETE FROM ${config.tables.integers} WHERE id = ${String(id)}`,
        { transactionId: transaction.id }
      )
      expect(deleted.recordCount).toBe(1n)
      await client.rollback(transaction)

      expect(await valuesOf(client, id)).toEqual([1n])
    })
  })

  describe("query within transaction", () => {
    it("executes query within transaction", async () => {
      const transaction = await client.beginTransaction()

      try {
        // Query within transaction
        const table = await client.query(`SELECT * FROM ${config.tables.integers} LIMIT 100`, {
          transactionId: transaction.id
        })
        // LIMIT 100 should return at most 100 rows
        expect(table.numRows).toBeGreaterThan(0)
        expect(table.numRows).toBeLessThanOrEqual(100)
      } finally {
        await client.rollback(transaction)
      }
    })
  })
})
