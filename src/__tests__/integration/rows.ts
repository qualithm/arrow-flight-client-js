/**
 * Rows the write tests add to `test.integers`.
 */
import type { FlightSqlClient } from "../../client"
import { config } from "./config"

/** The fixture's rows: id `i` has the value `10 * i`. */
export const FIXTURE_ROWS = 100

const table = config.tables.integers
let nextId = BigInt(Date.now()) * 1000n
const added: bigint[] = []

/** An id no other run or test uses, which `removeAddedRows` deletes the rows of. */
export function newId(): bigint {
  const id = nextId++
  added.push(id)
  return id
}

/** The values of the rows with this id, as the server has them now. */
export async function valuesOf(client: FlightSqlClient, id: bigint): Promise<bigint[]> {
  const rows = await client.query(`SELECT value FROM ${table} WHERE id = ${String(id)}`)
  return [...(rows.getChild("value") ?? [])] as bigint[]
}

/** Deletes every row added under an id from `newId`. */
export async function removeAddedRows(client: FlightSqlClient): Promise<void> {
  for (const id of added.splice(0)) {
    await client.executeUpdate(`DELETE FROM ${table} WHERE id = ${String(id)}`)
  }
}
