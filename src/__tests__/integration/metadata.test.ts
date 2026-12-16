/**
 * Integration tests for Flight SQL database metadata queries.
 *
 * Requires a running Arrow Flight SQL server.
 */
import type { Table } from "apache-arrow"
import { afterAll, beforeAll, describe, expect, it } from "vitest"

import { createFlightSqlClient, decodeIpcSchema, type FlightSqlClient } from "../../client"
import { config, serverAvailable } from "./config"

describe.skipIf(!serverAvailable)("Metadata Integration", () => {
  let client: FlightSqlClient

  beforeAll(async () => {
    // Use bearer token auth if available, otherwise basic auth
    const auth =
      config.bearerToken !== undefined
        ? { type: "bearer" as const, token: config.bearerToken }
        : { type: "basic" as const, credentials: config.credentials.admin }

    client = createFlightSqlClient({
      url: config.url,
      auth
    })

    // Only authenticate if using basic auth (bearer token is already set)
    if (config.bearerToken === undefined) {
      await client.authenticate()
    }
  })

  afterAll(() => {
    client.close()
  })

  const columnsOf = (table: Table): string[] => table.schema.fields.map((f) => f.name)
  const valuesIn = (table: Table, column: string): unknown[] => [...(table.getChild(column) ?? [])]

  it("getCatalogs returns the server's catalog", async () => {
    const catalogs = await client.getCatalogs()
    expect(columnsOf(catalogs)).toEqual(["catalog_name"])
    expect(valuesIn(catalogs, "catalog_name")).toEqual([config.catalog])
  })

  describe("getDbSchemas", () => {
    it("returns the schema of the fixtures", async () => {
      const schemas = await client.getDbSchemas()
      expect(columnsOf(schemas)).toEqual(["catalog_name", "db_schema_name"])
      expect(valuesIn(schemas, "db_schema_name")).toContain("test")
    })

    it("filters by catalog", async () => {
      const schemas = await client.getDbSchemas({ catalog: config.catalog })
      expect(valuesIn(schemas, "db_schema_name")).toContain("test")
      expect(new Set(valuesIn(schemas, "catalog_name"))).toEqual(new Set([config.catalog]))

      expect((await client.getDbSchemas({ catalog: "no_such_catalog" })).numRows).toBe(0)
    })

    it("filters by schema name pattern", async () => {
      const schemas = await client.getDbSchemas({ dbSchemaFilterPattern: "te%" })
      expect(valuesIn(schemas, "db_schema_name")).toEqual(["test"])
    })
  })

  describe("getTables", () => {
    const fixtures = Object.values(config.tables).map((name) => name.replace("test.", ""))

    it("returns the fixtures", async () => {
      const tables = await client.getTables({ dbSchemaFilterPattern: "test" })
      expect(columnsOf(tables)).toEqual([
        "catalog_name",
        "db_schema_name",
        "table_name",
        "table_type"
      ])
      expect(valuesIn(tables, "table_name")).toEqual(expect.arrayContaining(fixtures))
      expect(new Set(valuesIn(tables, "db_schema_name"))).toEqual(new Set(["test"]))
    })

    it("filters by table type", async () => {
      const tables = await client.getTables({ tableTypes: ["TABLE"] })
      expect(valuesIn(tables, "table_name")).toEqual(expect.arrayContaining(fixtures))
      expect(new Set(valuesIn(tables, "table_type"))).toEqual(new Set(["TABLE"]))

      expect((await client.getTables({ tableTypes: ["VIEW"] })).numRows).toBe(0)
    })

    it("filters by table name pattern", async () => {
      const exact = await client.getTables({ tableNameFilterPattern: "integers" })
      expect(valuesIn(exact, "table_name")).toEqual(["integers"])

      const prefixed = await client.getTables({ tableNameFilterPattern: "int%" })
      expect(valuesIn(prefixed, "table_name")).toEqual(["integers"])

      const none = await client.getTables({ tableNameFilterPattern: "no_such_table%" })
      expect(none.numRows).toBe(0)
    })

    it("includes each table's schema when asked", async () => {
      const tables = await client.getTables({
        tableNameFilterPattern: "integers",
        includeSchema: true
      })
      const [schema] = valuesIn(tables, "table_schema") as Uint8Array[]
      expect(decodeIpcSchema(schema).fields.map((f) => f.name)).toEqual(["id", "value"])
    })
  })

  it("getTableTypes returns the one type the server has", async () => {
    const tableTypes = await client.getTableTypes()
    expect(columnsOf(tableTypes)).toEqual(["table_type"])
    expect(valuesIn(tableTypes, "table_type")).toEqual(["TABLE"])
  })

  it("getPrimaryKeys returns no keys for a table that has none", async () => {
    const keys = await client.getPrimaryKeys("integers", {
      catalog: config.catalog,
      dbSchema: "test"
    })
    expect(columnsOf(keys)).toEqual([
      "catalog_name",
      "db_schema_name",
      "table_name",
      "column_name",
      "key_name",
      "key_sequence"
    ])
    expect(keys.numRows).toBe(0)
  })
})
