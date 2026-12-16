/**
 * Tests for testing/builders.ts
 */
import { describe, expect, it } from "vitest"

import { decodeFlightDataToTable, decodeIpcSchema } from "../../../client/ipc"
import {
  batchesToFlightData,
  collectFlightData,
  createEmptyFlightData,
  tableToFlightData
} from "../../../testing/builders"
import { createIntegerTable, createTestTable } from "../../../testing/helpers"
import { asyncIterable } from "../../../testing/streams"

describe("testing/builders", () => {
  describe("createEmptyFlightData", () => {
    it("returns a FlightData object", () => {
      const data = createEmptyFlightData()

      expect(data).toBeDefined()
    })

    it("has empty dataHeader", () => {
      const data = createEmptyFlightData()

      expect(data.dataHeader).toEqual(new Uint8Array(0))
    })

    it("has empty dataBody", () => {
      const data = createEmptyFlightData()

      expect(data.dataBody).toEqual(new Uint8Array(0))
    })

    it("has empty appMetadata", () => {
      const data = createEmptyFlightData()

      expect(data.appMetadata).toEqual(new Uint8Array(0))
    })
  })

  describe("collectFlightData", () => {
    it("collects all items from async iterable", async () => {
      const items = [createEmptyFlightData(), createEmptyFlightData()]
      const stream = asyncIterable(items)

      const result = await collectFlightData(stream)

      expect(result).toHaveLength(2)
    })

    it("returns empty array for empty stream", async () => {
      const stream = asyncIterable([])

      const result = await collectFlightData(stream)

      expect(result).toEqual([])
    })
  })

  describe("tableToFlightData", () => {
    it("encodes a table that decodes to the same rows", async () => {
      const table = createTestTable({ id: new Int32Array([1, 2, 3]), name: ["a", "b", "c"] })

      const decoded = await decodeFlightDataToTable(asyncIterable(await tableToFlightData(table)))

      expect([...(decoded.getChild("id") ?? [])]).toEqual([1, 2, 3])
      expect([...(decoded.getChild("name") ?? [])]).toEqual(["a", "b", "c"])
    })
  })

  describe("batchesToFlightData", () => {
    it("sends the schema first, then each batch in a message of its own", async () => {
      const { schema } = createIntegerTable(1)
      const batches = [createIntegerTable(2), createIntegerTable(3)].flatMap(
        (table) => table.batches
      )

      const messages = await batchesToFlightData(batches, schema)

      expect(messages).toHaveLength(3)
      expect(decodeIpcSchema(messages[0].dataHeader)).toEqual(schema)
      expect(messages[0].dataBody).toHaveLength(0)
      for (const [index, rows] of [
        [1, 2],
        [2, 3]
      ]) {
        expect(messages[index].dataBody.length).toBeGreaterThan(0)
        const alone = await decodeFlightDataToTable(asyncIterable([messages[0], messages[index]]))
        expect(alone.numRows).toBe(rows)
      }
    })

    it("sends the schema alone when there are no batches", async () => {
      const { schema } = createIntegerTable(1)

      const messages = await batchesToFlightData([], schema)

      expect(messages).toHaveLength(1)
      const decoded = await decodeFlightDataToTable(asyncIterable(messages))
      expect(decoded.numRows).toBe(0)
      expect(decoded.schema.fields.map(String)).toEqual(schema.fields.map(String))
    })
  })
})
