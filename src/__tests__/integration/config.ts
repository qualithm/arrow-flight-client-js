/**
 * Integration test configuration.
 *
 * Configure the Arrow Flight server connection via environment variables:
 * - FLIGHT_HOST: Host address (default: localhost)
 * - FLIGHT_PORT: Port number (default: 50051)
 * - FLIGHT_TLS: Enable TLS (default: false)
 * - FLIGHT_REQUIRED: Set to 1 to fail, not skip, when the server is unreachable
 */

import { createFlightClient, FlightConnectionError, FlightTimeoutError } from "../../client"

const host = process.env.FLIGHT_HOST ?? "localhost"
const port = parseInt(process.env.FLIGHT_PORT ?? "50051", 10)
const tls = process.env.FLIGHT_TLS === "true"
const bearerToken = process.env.FLIGHT_BEARER_TOKEN

export const config = {
  host,
  port,
  tls,
  bearerToken,

  /** Fully qualified URL for FlightClient */
  url: `${tls ? "https" : "http"}://${host}:${String(port)}`,

  // Test credentials (configure for your Flight server)
  credentials: {
    admin: { username: "admin", password: "admin123" },
    reader: { username: "reader", password: "reader123" },
    invalid: { username: "invalid", password: "wrong" }
  },

  // Test flight paths (configure for your Flight server)
  flights: {
    integers: ["test", "integers"],
    strings: ["test", "strings"],
    allTypes: ["test", "all_types"],
    empty: ["test", "empty"],
    large: ["test", "large"],
    nested: ["test", "nested"]
  },

  // Test tables (Flight SQL exposes flights as tables)
  tables: {
    integers: "test.integers",
    strings: "test.strings",
    allTypes: "test.all_types",
    empty: "test.empty",
    large: "test.large",
    nested: "test.nested"
  },

  // Server-specific catalog name (configure for your Flight SQL server)
  catalog: process.env.FLIGHT_CATALOG ?? "default"
} as const

/** How long a required server may take to start answering. */
const STARTUP_MS = 30_000

/**
 * Whether a Flight server answers. A refusal counts as an answer. An open port
 * alone does not, since Docker accepts connections before the server listens.
 */
async function isFlightAvailable(): Promise<boolean> {
  const client = createFlightClient({ url: config.url })
  try {
    for await (const _ of client.doAction(
      { type: "healthcheck", body: new Uint8Array() },
      { timeoutMs: 3000 }
    )) {
      // Only the call's outcome matters.
    }
    return true
  } catch (error) {
    return !(error instanceof FlightConnectionError || error instanceof FlightTimeoutError)
  } finally {
    client.close()
  }
}

async function probe(): Promise<boolean> {
  if (process.env.FLIGHT_REQUIRED !== "1") {
    return isFlightAvailable()
  }
  const deadline = Date.now() + STARTUP_MS
  while (!(await isFlightAvailable())) {
    if (Date.now() >= deadline) {
      throw new Error(`Flight server unreachable at ${config.url}`)
    }
    await new Promise((resolve) => setTimeout(resolve, 500))
  }
  return true
}

/**
 * Probed once per test file, so a missing server shows as skipped suites in the
 * run summary instead of tests that pass without asserting anything.
 */
export const serverAvailable = await probe()
