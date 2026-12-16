/**
 * FlightData builders for constructing test messages.
 *
 * @packageDocumentation
 */

import { create } from "@bufbuild/protobuf"
import type { RecordBatch, Schema, Table } from "apache-arrow"

import { encodeRecordBatchesToFlightData } from "../client/ipc.js"
import { type FlightData, FlightDataSchema } from "../gen/arrow/flight/Flight_pb.js"

/**
 * Create an empty FlightData message (keep-alive).
 *
 * @returns Empty FlightData message
 */
export function createEmptyFlightData(): FlightData {
  return create(FlightDataSchema, {
    dataHeader: new Uint8Array(0),
    dataBody: new Uint8Array(0),
    appMetadata: new Uint8Array(0)
  })
}

/**
 * Collect all FlightData messages from an async iterable into an array.
 *
 * Useful for testing stream consumers by materializing the stream.
 *
 * @param stream - Async iterable of FlightData messages
 * @returns Array of FlightData messages
 *
 * @example
 * ```ts
 * const table = createTestTable({ id: [1, 2, 3] })
 * const flightData = await collectFlightData(encodeTableToFlightData(table))
 * expect(flightData.length).toBeGreaterThan(0)
 * ```
 */
export async function collectFlightData(stream: AsyncIterable<FlightData>): Promise<FlightData[]> {
  const result: FlightData[] = []

  for await (const data of stream) {
    result.push(data)
  }

  return result
}

/**
 * Encode an Arrow Table as the FlightData messages a Flight server sends for it.
 *
 * @param table - Arrow Table to encode
 * @returns The schema message, then one message for each record batch
 *
 * @example
 * ```ts
 * const table = createTestTable({ id: [1, 2, 3], value: [1.1, 2.2, 3.3] })
 * const messages = await tableToFlightData(table)
 * const decoded = await decodeFlightDataToTable(asyncIterable(messages))
 * ```
 */
export async function tableToFlightData(table: Table): Promise<FlightData[]> {
  return batchesToFlightData(table.batches, table.schema)
}

/**
 * Encode Arrow RecordBatches as the FlightData messages a Flight server sends for them.
 *
 * @param batches - RecordBatches to encode; none gives the schema message alone
 * @param schema - Arrow Schema of the batches
 * @returns The schema message, then one message for each record batch, with any
 * dictionaries it needs before it
 */
export async function batchesToFlightData(
  batches: Iterable<RecordBatch>,
  schema: Schema
): Promise<FlightData[]> {
  return collectFlightData(encodeRecordBatchesToFlightData(batches, schema))
}
