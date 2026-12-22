/**
 * FlightSqlClient example.
 *
 * Demonstrates Arrow Flight SQL operations: executing queries, streaming
 * large result sets, prepared statements, transactions, and database metadata.
 *
 * Requires a running Arrow Flight SQL server.
 * Set `FLIGHT_HOST`, `FLIGHT_PORT` and `FLIGHT_TLS` to configure the connection, and
 * `FLIGHT_BEARER_TOKEN`, or `FLIGHT_USERNAME` and `FLIGHT_PASSWORD`, to sign in. The
 * defaults fit a sagitta server with its test fixtures.
 *
 * @example
 * ```bash
 * bun run examples/flight-sql-client.ts
 * ```
 */

/* eslint-disable no-console */

import {
  createFlightSqlClient,
  FlightConnectionError,
  FlightError,
  FlightServerError,
  FlightStatusCode
} from "@qualithm/arrow-flight-client"
import { tableFromArrays } from "apache-arrow"

const host = process.env.FLIGHT_HOST ?? "localhost"
const port = parseInt(process.env.FLIGHT_PORT ?? "50051", 10)
const tls = process.env.FLIGHT_TLS === "true"
const bearerToken = process.env.FLIGHT_BEARER_TOKEN
const username = process.env.FLIGHT_USERNAME ?? "admin"
const password = process.env.FLIGHT_PASSWORD ?? "admin123"

// A name no other run uses
const exampleTable = `test.example_${String(Date.now())}`

const url = `${tls ? "https" : "http"}://${host}:${String(port)}`

const client = createFlightSqlClient({
  url,
  auth:
    bearerToken !== undefined
      ? { type: "bearer", token: bearerToken }
      : { type: "basic", credentials: { username, password } }
})

console.log(`Server: ${url}`)

// Execute a simple query and print results.
async function simpleQuery(): Promise<void> {
  console.log("--- Simple query ---")

  try {
    const table = await client.query("SELECT 1 AS value, 'hello' AS message")

    console.log(`Rows: ${String(table.numRows)}`)
    console.log(`Columns: ${table.schema.fields.map((f) => f.name).join(", ")}`)

    // Access values
    for (let i = 0; i < table.numRows; i++) {
      const row: Record<string, unknown> = {}
      for (let j = 0; j < table.schema.fields.length; j++) {
        row[table.schema.fields[j].name] = String(table.getChildAt(j)?.get(i))
      }
      console.log(`Row ${String(i)}: ${JSON.stringify(row)}`)
    }
  } catch (error) {
    handleError(error)
  }
}

// Stream large result sets in batches.
async function streamingQuery(): Promise<void> {
  console.log("\n--- Streaming query ---")

  try {
    // Use queryBatches for large result sets to avoid loading all data into memory
    let totalRows = 0
    let batchCount = 0

    for await (const batch of client.queryBatches("SELECT * FROM test.large LIMIT 1000")) {
      batchCount++
      totalRows += batch.numRows
      console.log(`Batch ${String(batchCount)}: ${String(batch.numRows)} rows`)
    }

    console.log(`Total: ${String(totalRows)} rows in ${String(batchCount)} batches`)
  } catch (error) {
    handleError(error)
  }
}

// Prepare and execute a reusable statement.
async function preparedStatement(): Promise<void> {
  console.log("\n--- Prepared statement ---")

  try {
    // Prepare a statement for reuse
    const stmt = await client.prepare("SELECT * FROM test.integers WHERE id = ?")

    console.log(`Statement prepared (handle: ${String(stmt.handle.length)} bytes)`)

    // Bind a value to the placeholder and execute
    const table = await client.executePrepared(
      stmt,
      tableFromArrays({ id: BigInt64Array.from([42n]) }).batches
    )
    console.log(`Result: ${String(table.numRows)} rows`)

    // Always close prepared statements when done
    await client.closePreparedStatement(stmt)
    console.log("Statement closed")
  } catch (error) {
    handleError(error)
  }
}

// Execute statements within an atomic transaction.
async function transaction(): Promise<void> {
  console.log("\n--- Transaction ---")

  try {
    // Begin a transaction. A server without them refuses here, before anything is written
    const txn = await client.beginTransaction().catch((error: unknown) => {
      if (FlightServerError.isError(error) && error.code === FlightStatusCode.Unimplemented) {
        return undefined
      }
      throw error
    })
    if (txn === undefined) {
      console.log("The server does not support transactions")
      return
    }
    console.log(`Transaction started (id: ${String(txn.id.length)} bytes)`)

    try {
      // Execute updates within the transaction
      const result1 = await client.executeUpdate(
        `INSERT INTO ${exampleTable} (name, email) VALUES ('Bob', 'bob@example.com')`,
        { transactionId: txn.id }
      )
      console.log(`Insert 1: ${String(result1.recordCount)} rows affected`)

      const result2 = await client.executeUpdate(
        `INSERT INTO ${exampleTable} (name, email) VALUES ('Eve', 'eve@example.com')`,
        { transactionId: txn.id }
      )
      console.log(`Insert 2: ${String(result2.recordCount)} rows affected`)

      // Commit the transaction
      await client.commit(txn)
      console.log("Transaction committed")
    } catch (error) {
      // Rollback on error
      await client.rollback(txn)
      console.log("Transaction rolled back")
      throw error
    }
  } catch (error) {
    handleError(error)
  }
}

// Retrieve database catalogs, schemas, and tables.
async function databaseMetadata(): Promise<void> {
  console.log("\n--- Database metadata ---")

  try {
    // List catalogs
    const catalogs = await client.getCatalogs()
    console.log(`Catalogs: ${String(catalogs.numRows)}`)

    // List schemas
    const schemas = await client.getDbSchemas({})
    console.log(`Schemas: ${String(schemas.numRows)}`)

    // List tables
    const tables = await client.getTables({})
    console.log(`Tables: ${String(tables.numRows)}`)

    // Print first few tables
    for (let i = 0; i < Math.min(5, tables.numRows); i++) {
      const catalog = String(tables.getChildAt(0)?.get(i) ?? "")
      const schema = String(tables.getChildAt(1)?.get(i) ?? "")
      const tableName = String(tables.getChildAt(2)?.get(i) ?? "")
      const tableType = String(tables.getChildAt(3)?.get(i) ?? "")
      console.log(`  ${catalog}.${schema}.${tableName} (${tableType})`)
    }

    // Get table types
    const tableTypes = await client.getTableTypes()
    console.log(`\nTable types: ${String(tableTypes.numRows)}`)
    for (let i = 0; i < tableTypes.numRows; i++) {
      console.log(`  ${String(tableTypes.getChildAt(0)?.get(i))}`)
    }
  } catch (error) {
    handleError(error)
  }
}

// Run `use` with a table of the example's own, dropped once it is done.
async function withExampleTable(use: () => Promise<void>): Promise<void> {
  try {
    await client.executeUpdate(`CREATE TABLE ${exampleTable} (name VARCHAR, email VARCHAR)`)
    try {
      await use()
    } finally {
      await client.executeUpdate(`DROP TABLE ${exampleTable}`)
    }
  } catch (error) {
    handleError(error)
  }
}

// Execute INSERT, UPDATE, and DELETE statements.
async function executeUpdate(): Promise<void> {
  console.log("\n--- Execute update ---")

  try {
    // INSERT
    const insertResult = await client.executeUpdate(
      `INSERT INTO ${exampleTable} (name, email) VALUES ('Alice', 'alice@example.com')`
    )
    console.log(`Inserted ${String(insertResult.recordCount)} row(s)`)

    // UPDATE
    const updateResult = await client.executeUpdate(
      `UPDATE ${exampleTable} SET email = 'alice.new@example.com' WHERE name = 'Alice'`
    )
    console.log(`Updated ${String(updateResult.recordCount)} row(s)`)

    // DELETE
    const deleteResult = await client.executeUpdate(
      `DELETE FROM ${exampleTable} WHERE name = 'Alice'`
    )
    console.log(`Deleted ${String(deleteResult.recordCount)} row(s)`)
  } catch (error) {
    handleError(error)
  }
}

// Report a flight error by its type, and fail the run without stopping it.
function handleError(error: unknown): void {
  process.exitCode = 1
  if (FlightConnectionError.isError(error)) {
    console.error(`connection error: ${error.message}`)
  } else if (FlightError.isError(error)) {
    console.error(`flight error: ${error.message}`)
  } else {
    throw error
  }
}

async function main(): Promise<void> {
  console.log("=== Flight SQL Client ===\n")
  try {
    // A bearer token goes with every call. A username and password are exchanged for one first
    if (bearerToken === undefined) {
      await client.authenticate()
    }
    await simpleQuery()
    await databaseMetadata()
    await streamingQuery()
    await preparedStatement()
    await withExampleTable(async () => {
      await transaction()
      await executeUpdate()
    })
  } finally {
    client.close()
  }
  if (process.exitCode === undefined) {
    console.log("\nDone.")
  }
}

main().catch((error: unknown) => {
  console.error(error)
  process.exit(1)
})
