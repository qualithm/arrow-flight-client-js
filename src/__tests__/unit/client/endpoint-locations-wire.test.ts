import { execFile } from "node:child_process"
import { mkdtemp, readFile, rm } from "node:fs/promises"
import * as http2 from "node:http2"
import type { AddressInfo } from "node:net"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { promisify } from "node:util"

import { create } from "@bufbuild/protobuf"
import { Code, ConnectError, type ConnectRouter } from "@connectrpc/connect"
import { connectNodeAdapter } from "@connectrpc/connect-node"
import { Table, Utf8, vectorFromArray } from "apache-arrow"
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest"

import { FlightCancelledError, FlightError } from "../../../client/errors.js"
import { FlightClient } from "../../../client/flight-client.js"
import { FlightSqlClient } from "../../../client/flight-sql-client.js"
import { encodeTableToFlightData } from "../../../client/ipc.js"
import type { FlightClientOptions } from "../../../client/types.js"
import {
  type FlightData,
  type FlightEndpoint,
  FlightEndpointSchema,
  FlightInfoSchema,
  FlightService
} from "../../../gen/arrow/flight/Flight_pb.js"

/** Which server got each DoGet, with the ticket and the authorization header it carried. */
let fetched: [server: string, ticket: number, authorization: string | null][] = []
let endpoints: FlightEndpoint[] = []
/** Servers that refuse, and those that fail after their first message. */
let refusing: string[] = []
let failing: string[] = []

const listeners: http2.Http2Server[] = []
const clients: { close: () => void }[] = []

const routes =
  (name: string) =>
  (router: ConnectRouter): void => {
    router.service(FlightService, {
      getFlightInfo: () => create(FlightInfoSchema, { endpoint: endpoints }),
      async *doGet({ ticket }, { requestHeader }) {
        fetched.push([name, ticket[0], requestHeader.get("authorization")])
        if (refusing.includes(name)) {
          throw new ConnectError("not here", Code.NotFound)
        }
        const table = new Table({ server: vectorFromArray([name], new Utf8()) })
        for await (const message of encodeTableToFlightData(table)) {
          yield message
          if (failing.includes(name)) {
            throw new ConnectError("broke off", Code.Internal)
          }
        }
      }
    })
  }

async function serve(name: string, tls?: http2.SecureServerOptions): Promise<string> {
  const handler = connectNodeAdapter({ routes: routes(name) })
  const server = tls ? http2.createSecureServer(tls, handler) : http2.createServer(handler)
  listeners.push(server)
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))
  return `127.0.0.1:${String((server.address() as AddressInfo).port)}`
}

let origin: string
let workerA: string
let workerB: string

beforeAll(async () => {
  origin = await serve("origin")
  workerA = await serve("a")
  workerB = await serve("b")
})

beforeEach(() => {
  fetched = []
  endpoints = []
  refusing = []
  failing = []
})

afterEach(() => {
  for (const client of clients.splice(0)) {
    client.close()
  }
})

afterAll(async () => {
  await Promise.all(
    listeners.map(
      async (server) =>
        new Promise<void>((resolve) => {
          server.close(() => {
            resolve()
          })
        })
    )
  )
})

function connect(options: Partial<FlightClientOptions> = {}): FlightClient {
  const client = new FlightClient({ url: `http://${origin}`, ...options })
  clients.push(client)
  return client
}

const endpoint = (ticket: number, ...uris: string[]): FlightEndpoint =>
  create(FlightEndpointSchema, {
    ticket: { ticket: new Uint8Array([ticket]) },
    location: uris.map((uri) => ({ uri }))
  })

async function drain(stream: AsyncIterable<FlightData>): Promise<void> {
  for await (const _ of stream) {
    // drain
  }
}

const servers = (): string[] => fetched.map(([name]) => name)

describe("an endpoint's ticket", () => {
  it("goes to the server each endpoint names, for queries and prepared queries", async () => {
    endpoints = [endpoint(1, `grpc+tcp://${workerA}`), endpoint(2, `grpc://${workerB}`)]
    const client = new FlightSqlClient(connect())

    const table = await client.query("SELECT 1")
    expect([...(table.getChild("server") ?? [])]).toEqual(["a", "b"])
    const statement = {
      handle: new Uint8Array([1]),
      datasetSchema: new Uint8Array(),
      parameterSchema: new Uint8Array()
    }
    await client.executePrepared(statement)
    await client.getCatalogs()

    const once = [
      ["a", 1, null],
      ["b", 2, null]
    ]
    expect(fetched).toEqual([...once, ...once, ...once])
  })

  it("stays on the connection when no location is named or reuse is asked for", async () => {
    const client = connect()
    await drain(client.fetchEndpoint(endpoint(1)))
    await drain(client.fetchEndpoint(endpoint(2, "arrow-flight-reuse-connection://?")))
    await drain(client.fetchEndpoint(endpoint(3, `grpc://${origin}`)))
    expect(servers()).toEqual(["origin", "origin", "origin"])
  })

  it("goes to the next location when one fails before any data", async () => {
    refusing = ["a"]
    const unreachable = "grpc://127.0.0.1:1"
    await drain(
      connect().fetchEndpoint(
        endpoint(1, unreachable, `grpc://${workerA}`, "https://bucket/key", `grpc://${workerB}`)
      )
    )
    expect(servers()).toEqual(["a", "b"])
  })

  it("rejects with the last location's error when every one fails", async () => {
    refusing = ["a", "b"]
    await expect(
      drain(connect().fetchEndpoint(endpoint(1, `grpc://${workerA}`, `grpc://${workerB}`)))
    ).rejects.toMatchObject({ code: "not_found" })
    expect(servers()).toEqual(["a", "b"])
  })

  it("goes nowhere else once data has come, or the call is cancelled", async () => {
    failing = ["a"]
    const both = endpoint(1, `grpc://${workerA}`, `grpc://${workerB}`)
    await expect(drain(connect().fetchEndpoint(both))).rejects.toMatchObject({ code: "internal" })
    await expect(
      drain(connect().fetchEndpoint(both, { signal: AbortSignal.abort() }))
    ).rejects.toBeInstanceOf(FlightCancelledError)
    expect(servers()).toEqual(["a"])
  })
})

describe("an endpoint the client cannot fetch", () => {
  it.each([
    ["https://bucket.example/key?signature=secret", 'scheme "https" is not supported'],
    ["grpc+unix:///tmp/flight.sock", 'scheme "grpc+unix" is not supported'],
    ["worker-a", 'scheme "" is not supported'],
    ["grpc://", '"grpc://" is not a valid URI']
  ])("at %s is refused, not skipped", async (uri, problem) => {
    // A server leaves the ticket of an https location empty
    const { location } = endpoint(1, uri)
    const fetching = drain(connect().fetchEndpoint(create(FlightEndpointSchema, { location })))
    await expect(fetching).rejects.toThrow(
      new FlightError(`cannot fetch endpoint: location ${problem}`)
    )
  })

  it("over cleartext is refused when the client's own connection is encrypted", async () => {
    const client = connect({ url: "https://flight.example", auth: { type: "bearer", token: "t" } })
    await expect(drain(client.fetchEndpoint(endpoint(1, `grpc+tcp://${workerA}`)))).rejects.toThrow(
      `"grpc+tcp://${workerA}" is not encrypted`
    )
    expect(fetched).toEqual([])
  })

  it("yields nothing when it has no ticket", async () => {
    await drain(connect().fetchEndpoint(create(FlightEndpointSchema)))
    expect(fetched).toEqual([])
  })
})

describe("a client opened for a location", () => {
  it("sends the same credentials, and is kept for the next endpoint", async () => {
    const client = connect({ auth: { type: "bearer", token: "secret" } })
    const sessions = new Set<http2.Http2Session | undefined>()
    listeners[1].on("stream", ({ session }: http2.ServerHttp2Stream) => {
      sessions.add(session)
    })
    await drain(client.fetchEndpoint(endpoint(1, `grpc://${workerA}`)))
    await drain(client.fetchEndpoint(endpoint(2, `grpc://${workerA}`)))
    expect(fetched).toEqual([
      ["a", 1, "Bearer secret"],
      ["a", 2, "Bearer secret"]
    ])
    expect(sessions.size).toBe(1)
  })

  it("closes with the client that opened it", async () => {
    const client = connect()
    const stream = client.fetchEndpoint(endpoint(1, `grpc://${workerA}`))[Symbol.asyncIterator]()
    await stream.next()
    client.close()
    await expect(
      (async () => {
        while ((await stream.next()).done !== true) {
          // drain
        }
      })()
    ).rejects.toBeInstanceOf(FlightCancelledError)
  })

  it("trusts the same certificate authority", async () => {
    const dir = await mkdtemp(join(tmpdir(), "flight-tls-"))
    try {
      const [key, cert] = [join(dir, "key.pem"), join(dir, "cert.pem")]
      await promisify(execFile)("openssl", [
        ...["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1"],
        ...["-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1"],
        ...["-keyout", key, "-out", cert]
      ])
      const pair = { key: await readFile(key), cert: await readFile(cert) }
      const secureOrigin = await serve("secure origin", pair)
      const secureWorker = await serve("secure worker", pair)
      endpoints = [endpoint(1, `grpc+tls://${secureWorker}`)]

      const client = connect({ url: `https://${secureOrigin}`, tls: { ca: pair.cert } })
      await new FlightSqlClient(client).query("SELECT 1")

      expect(servers()).toEqual(["secure worker"])
    } finally {
      await rm(dir, { recursive: true })
    }
  })
})
