# Arrow Flight Client

[![CI](https://github.com/qualithm/arrow-flight-client-js/actions/workflows/ci.yaml/badge.svg)](https://github.com/qualithm/arrow-flight-client-js/actions/workflows/ci.yaml)
[![codecov](https://codecov.io/gh/qualithm/arrow-flight-client-js/graph/badge.svg)](https://codecov.io/gh/qualithm/arrow-flight-client-js)
[![npm](https://img.shields.io/npm/v/@qualithm/arrow-flight-client)](https://www.npmjs.com/package/@qualithm/arrow-flight-client)

Server-side Arrow Flight and Flight SQL client for JavaScript and TypeScript. Speaks gRPC over
HTTP/2 to any Apache Arrow Flight or Flight SQL server.

## Features

- **Flight RPC** — All core methods: listFlights, getFlightInfo, doGet, doPut, doAction, etc.
- **Flight SQL** — SQL queries, prepared statements, transactions, and database metadata
- **Authentication** — Bearer tokens, mTLS, Flight Handshake (BasicAuth), and rotating credentials
- **Arrow IPC** — Encode/decode Apache Arrow data for streaming transfers
- **Server runtimes** — Node.js 22.12+, Bun and Deno. It needs `node:http2`, so importing it in a
  browser or a Worker throws a `FlightError` that says so

## Installation

```bash
bun add @qualithm/arrow-flight-client
# or
npm install @qualithm/arrow-flight-client
```

## Quick Start

```ts
import { createFlightClient, decodeFlightDataToTable } from "@qualithm/arrow-flight-client"

const client = createFlightClient({
  url: "http://localhost:50051",
  auth: { type: "bearer", token: "your-token" }
})

// List available flights
for await (const info of client.listFlights()) {
  console.log(info.flightDescriptor?.path)
}

// Fetch data
const flightInfo = await client.getFlightInfo({ type: "path", path: ["my", "dataset"] })
const ticket = flightInfo.endpoint[0]?.ticket
if (ticket === undefined) throw new Error("flight has no ticket")
const table = await decodeFlightDataToTable(client.doGet(ticket))

console.log(`Received ${table.numRows} rows`)

client.close()
```

## Usage

### FlightSqlClient (SQL Operations)

```ts
import { createFlightSqlClient } from "@qualithm/arrow-flight-client"
import { tableFromArrays } from "apache-arrow"

const client = createFlightSqlClient({
  url: "http://localhost:50051",
  auth: { type: "bearer", token: "your-token" }
})

// Execute a query
const table = await client.query("SELECT * FROM users LIMIT 10")
console.log(`Got ${table.numRows} rows`)

// Stream large results, one batch in memory at a time
for await (const batch of client.queryBatches("SELECT * FROM large_table")) {
  console.log(`Batch: ${batch.numRows} rows`)
}

// Prepared statements
const stmt = await client.prepare("SELECT * FROM users WHERE id = ?")
const result = await client.executePrepared(stmt, tableFromArrays({ id: [42] }).batches)
await client.closePreparedStatement(stmt)

// Transactions
const txn = await client.beginTransaction()
try {
  await client.executeUpdate("INSERT INTO users (name) VALUES ('Alice')", {
    transactionId: txn.id
  })
  await client.commit(txn)
} catch (error) {
  await client.rollback(txn)
  throw error
}

// Database metadata
const catalogs = await client.getCatalogs()
const schemas = await client.getDbSchemas({})
const tables = await client.getTables({})

client.close()
```

### Authentication

#### Bearer Token

```ts
const client = createFlightClient({
  url: "https://flight-server:50051",
  auth: { type: "bearer", token: "your-api-token" }
})
```

#### Basic Auth (Flight Handshake)

```ts
const client = createFlightClient({
  url: "https://flight-server:50051",
  auth: {
    type: "basic",
    credentials: { username: "user", password: "pass" }
  }
})
```

The client performs the Flight Handshake RPC before its first call and sends the session token it
returns. The handshake carries the credentials in an `authorization: Basic` header and as a
`BasicAuth` payload, and takes the token from the response's `authorization: Bearer` header or else
its payload, so it works with servers of either style. A new bearer token in any later response
header replaces the session token. When the server rejects that session as `UNAUTHENTICATED`,
because it expired or the server restarted, the client handshakes again and retries the call once,
as described under [Rotating Credentials](#rotating-credentials). Call `client.authenticate()` only
to check the credentials early.

#### Rotating Credentials

For credentials that expire or rotate, supply an `authProvider` instead of a static `auth`. The
client resolves credentials through it before the first request and again whenever the server
rejects a call as unauthenticated, so a long-lived client picks up a rotation without being
reconstructed.

```ts
const client = createFlightClient({
  url: "https://flight-server:50051",
  authProvider: async () => ({
    type: "bearer",
    token: await fetchFreshToken()
  })
})
```

The resolved credential is cached, so the provider is not consulted per request. A rejected call is
retried once with fresh credentials; if it is rejected again the error is surfaced. Concurrent
rejections share a single refresh. Only `UNAUTHENTICATED` counts as a rejection: a
`PERMISSION_DENIED` answer rejects at once with a `FlightPermissionError`, since fresh credentials
for the same identity would not change it.

Two calls are not retried: `doPut`, because its input stream has already been partly consumed and
cannot be replayed, and any server stream that had already delivered a message before the rejection,
which would otherwise repeat its opening messages. Both refresh the credentials and then surface
`FlightAuthError`, so the caller can retry at once.

If the provider itself throws or rejects, the call fails with a `FlightAuthError` naming the
operation, with the provider's error as its `cause`.

#### mTLS

```ts
import { readFileSync } from "node:fs"

const client = createFlightClient({
  url: "https://flight-server:50051",
  tls: {
    ca: readFileSync("ca.pem"),
    cert: readFileSync("client.pem"),
    key: readFileSync("client-key.pem")
  }
})
```

`tls` requires an `https://` URL; the client throws a `FlightError` on any other scheme rather than
connect in cleartext.

### Message Size and Compression

Each message the server sends is checked against `readMaxBytes` before it is buffered, and again
after decompression. A larger message fails the call with a `FlightMessageSizeError` whose `limit`
and `limitBytes` name the limit.

```ts
import { compressionGzip } from "@connectrpc/connect-node"

const client = createFlightClient({
  url: "https://flight-server:50051",
  readMaxBytes: 16 * 1024 * 1024,
  sendCompression: compressionGzip
})
```

| Option              | Default             | Effect                                           |
| ------------------- | ------------------- | ------------------------------------------------ |
| `readMaxBytes`      | `67108864` (64 MiB) | Largest single message accepted from the server  |
| `writeMaxBytes`     | `4294967295`        | Largest single message sent to the server        |
| `sendCompression`   | none (uncompressed) | Compression applied to request messages          |
| `acceptCompression` | gzip and Brotli     | Response compression accepted; `[]` accepts none |

Both limits take an integer from 1 to 4294967295 and apply per message, not per stream.

### Receive Windows

HTTP/2 caps how much response data can be in flight before the client acknowledges it, both for each
call and for the whole connection, which every concurrent call shares. Read throughput is bounded
near one window per round trip, so the client raises both windows above the protocol's 64 KiB
default. Larger windows let more unread data buffer in memory.

| Option                  | Default             | Effect                             |
| ----------------------- | ------------------- | ---------------------------------- |
| `connectionWindowBytes` | `16777216` (16 MiB) | Receive window shared by all calls |
| `streamWindowBytes`     | `16777216` (16 MiB) | Receive window for each call       |

Both take an integer from 65535 to 2147483647.

### Deadlines and Keepalive

`timeoutMs` is the deadline for each unary call (`getFlightInfo`, `pollFlightInfo`, `getSchema`) and
for `handshake`. Streaming calls (`doGet`, `doPut`, `doAction`, `listFlights`, `listActions`) have
no default deadline, so a long transfer is never cut off. Every call takes a `CallOptions` argument
to set its own `timeoutMs` or `signal`. A call past its deadline rejects with a
`FlightTimeoutError`; an aborted signal rejects with a `FlightCancelledError`.

```ts
const client = new FlightClient({ url: "https://flight-server:50051", timeoutMs: 5_000 })

// Bound a whole stream
for await (const data of client.doGet(ticket, { timeoutMs: 60_000 })) {
  handle(data)
}

// Bound a Flight SQL query, including its result transfer
const table = await sqlClient.query("SELECT * FROM users", {
  signal: AbortSignal.timeout(10_000)
})
```

Leaving a stream's loop early, by `break`, `return` or a throw, cancels its call on the server.

A query bounded by a signal, `AbortSignal.timeout()` included, rejects with a
`FlightCancelledError`, not a `FlightTimeoutError`. `query`, `queryBatches`, `queryStream`,
`getQueryInfo` and every catalog read, such as `getTables`, take a `signal`; prepared statements use
only the client's `timeoutMs` and the keepalive.

A server can limit how many calls one connection carries at once. Calls over its limit wait, in
order, until another finishes; a stream counts until it ends or you leave it. A call the server
still refuses to start is sent once more, then rejects with a `FlightConnectionError`.

While calls are in flight, the client pings a connection that has received nothing for
`pingIntervalMs`, and closes it if the ping goes unanswered for `pingTimeoutMs`. Its calls then
reject with a `FlightConnectionError`, so a connection that stops answering fails a stream instead
of hanging it.

| Option                    | Default           | Effect                                            |
| ------------------------- | ----------------- | ------------------------------------------------- |
| `timeoutMs`               | `30000`           | Deadline for unary calls and `handshake`; `0` off |
| `pingIntervalMs`          | `30000`           | Quiet time before a keepalive ping                |
| `pingTimeoutMs`           | `15000`           | Wait for a ping answer before closing             |
| `idleConnectionTimeoutMs` | `900000` (15 min) | Time an unused connection stays open              |

### Headers per Call

`headers` are fixed when the client is created. For a header that differs from call to call, such as
a trace context, pass `callHeaders`, which the client reads as it sends each call. A streaming call
is sent when you start to iterate it:

```typescript
const client = createFlightSqlClient({
  url: "https://flight.example.com:8815",
  callHeaders: () => ({ traceparent: currentTraceparent() })
})
```

### Closing the Client

`close()` is teardown for the whole client. It cancels every call in flight, so pending calls and
streams being read reject with a `FlightCancelledError`, and closes the HTTP/2 connection. Every
later call rejects the same way. To cancel one call on a client others share, pass that call a
`signal` instead.

Both clients also close at the end of an `await using` scope:

```ts
await using client = createFlightSqlClient({ url: "https://flight-server:50051" })
const table = await client.query("SELECT * FROM users")
```

### Results on Other Servers

A distributed server can answer `getFlightInfo` with endpoints on other servers. Flight SQL queries
fetch each one from the server that holds it. With `FlightClient`, use `fetchEndpoint`:

```ts
const info = await client.getFlightInfo({ type: "path", path: ["my", "dataset"] })
for (const endpoint of info.endpoint) {
  for await (const batch of decodeFlightDataStream(client.fetchEndpoint(endpoint))) {
    console.log(`Batch: ${batch.numRows} rows`)
  }
}
```

The client sends its authentication, headers and TLS options to every server the `FlightInfo` names,
so connect only to servers you trust to name others. It supports `grpc`, `grpc+tcp` and `grpc+tls`
locations, and refuses an unencrypted one when its own connection is encrypted. An endpoint with
only other locations, such as a presigned `https` URL, rejects with a `FlightError`.

Endpoints are read one after another in the order the server lists them, whether or not it sets
`FlightInfo.ordered`. One that has reached its `expirationTime`, or will within a few seconds, is
renewed first if the server offers `RenewFlightEndpoint`. Without it, an expired endpoint rejects
with a `FlightError` that says when it expired.

### Arrow IPC Utilities

```ts
import {
  encodeTableToFlightData,
  decodeFlightDataToTable,
  decodeFlightDataStream
} from "@qualithm/arrow-flight-client"
import { tableFromArrays } from "apache-arrow"

// Create Arrow data
const table = tableFromArrays({
  id: Int32Array.from([1, 2, 3]),
  name: ["Alice", "Bob", "Charlie"]
})

// Encode for upload
const flightData = encodeTableToFlightData(table)

// Decode a stream
const receivedTable = await decodeFlightDataToTable(flightData)

// Stream batches
for await (const batch of decodeFlightDataStream(encodeTableToFlightData(table))) {
  console.log(`Batch: ${batch.numRows} rows`)
}
```

`decodeIpcSchema` decodes the schema in a `FlightInfo`, a `SchemaResult`, a prepared statement or
the `table_schema` column of `getTables({ includeSchema: true })`:

```ts
import { decodeIpcSchema } from "@qualithm/arrow-flight-client"

const info = await client.getFlightInfo({ type: "path", path: ["my", "dataset"] })
const columns = decodeIpcSchema(info.schema).fields.map((field) => field.name)
```

A stream with no messages has no schema of its own. Pass one to decode it to an empty table, as
Flight SQL queries do: `decodeFlightDataToTable(stream, { schema: decodeIpcSchema(info.schema) })`.

Decoding checks the offsets of every string, binary, list and map column and the indices of every
dictionary column, and rejects with a `FlightDecodeError` naming the field when they are corrupt or
a dictionary is missing. apache-arrow would read them as wrong, empty or null values without an
error. The check reads each offset and index once per batch; for a server you trust, skip it with
`decodeFlightDataStream(stream, { validateValues: false })`. Flight SQL queries always check, so to
skip it there, decode `queryStream` yourself.

Each encoded FlightData message holds at most `maxFlightDataBytes` (default 2 MiB) of header and
body. A larger record batch is sent as row ranges, with dictionary columns re-encoded per range. Set
it below the server's gRPC message limit with
`encodeTableToFlightData(table, { maxFlightDataBytes })` or the third argument of `executePrepared`
and `executePreparedUpdate`.

Parameters for a prepared statement are Arrow record batches with one column for each placeholder,
in order. Column names don't matter. Numbers and dictionary-encoded strings, which is what
`tableFromArrays` makes of JavaScript arrays, are converted to the types the server declares.

### Arrow Values as JavaScript Rows

A query returns an apache-arrow `Table`, whose own getters drop a decimal's scale and turn
microsecond and nanosecond timestamps into fractional milliseconds. `toJsonRows` converts a table to
plain objects without losing a digit.

```ts
import { toJsonRows } from "@qualithm/arrow-flight-client"

const table = await client.query("SELECT id, price, created_at FROM orders")
const rows = toJsonRows(table)
// [{ id: 1, price: "1.50", created_at: "2026-11-21T00:00:00.123456Z" }]
```

| Arrow type                    | JavaScript value                                                                  |
| ----------------------------- | --------------------------------------------------------------------------------- |
| Decimal                       | String with the scale applied: `"1.50"`                                           |
| Timestamp, with a time zone   | ISO 8601 string at the unit's full precision, in UTC: `"…00.123456Z"`             |
| Timestamp, without one        | The same, with no `Z`: a wall-clock time                                          |
| Int64, Uint64, Duration, Time | `number`, or a decimal string beyond ±(2^53 − 1)                                  |
| List, FixedSizeList, Struct   | Array or object, with these rules applied inside                                  |
| Dictionary                    | The value it stands for                                                           |
| Anything else                 | The value apache-arrow gives: a string, number, boolean, `Uint8Array` or `MapRow` |

Pass `{ int64: "bigint" }` to get every 64-bit integer as a `bigint`, and `{ timestamp: "epoch" }`
to get a timestamp as the integer count of its own unit since 1970-01-01.

### Uploading Data

`withDescriptor` attaches what an upload is for, a dataset path or a command, to its first message:

```ts
import { encodeTableToFlightData, withDescriptor } from "@qualithm/arrow-flight-client"

const upload = withDescriptor(encodeTableToFlightData(table), {
  type: "path",
  path: ["my", "table"]
})
for await (const result of client.doPut(upload)) {
  console.log("server acknowledged:", result.appMetadata)
}
```

### Error Handling

```ts
import {
  FlightError,
  FlightConnectionError,
  FlightAuthError,
  FlightCancelledError,
  FlightMessageSizeError,
  FlightPermissionError,
  FlightServerError,
  FlightTimeoutError
} from "@qualithm/arrow-flight-client"

try {
  await client.query("SELECT * FROM users")
} catch (error) {
  if (FlightConnectionError.isError(error)) {
    console.error(`cannot reach ${error.url}:`, error.message)
  } else if (FlightTimeoutError.isError(error)) {
    console.error(`no answer within ${error.timeoutMs} ms:`, error.message)
  } else if (FlightCancelledError.isError(error)) {
    console.error("call cancelled:", error.message)
  } else if (FlightAuthError.isError(error)) {
    console.error("authentication failed:", error.message)
  } else if (FlightPermissionError.isError(error)) {
    console.error("not allowed:", error.message)
  } else if (FlightMessageSizeError.isError(error)) {
    console.error(`message over ${error.limit} (${error.limitBytes} bytes):`, error.message)
  } else if (FlightServerError.isError(error)) {
    console.error(`server error (${error.code}):`, error.message)
  } else if (FlightError.isError(error)) {
    console.error("flight error:", error.message)
  }
}
```

| Error                   | Raised when                                                                                          |
| ----------------------- | ---------------------------------------------------------------------------------------------------- |
| `FlightConnectionError` | The server is unreachable: refused, reset or unresolvable connection, or a gRPC `UNAVAILABLE` status |
| `FlightTimeoutError`    | The call's deadline passed (`DEADLINE_EXCEEDED`)                                                     |
| `FlightCancelledError`  | The call was cancelled (`CANCELLED`), or the client is closed                                        |
| `FlightAuthError`       | The credentials were refused (`UNAUTHENTICATED`) or could not be obtained                            |
| `FlightPermissionError` | The credentials were accepted but the call is not allowed (`PERMISSION_DENIED`)                      |
| `FlightServerError`     | Any other server status                                                                              |

Each error keeps the underlying `ConnectError` as `cause`. A `FlightServerError` also holds:

| Field           | Value                                                                                                           |
| --------------- | --------------------------------------------------------------------------------------------------------------- |
| `code`          | The gRPC status as a `FlightStatusCode`, its lowercase name: `FlightStatusCode.NotFound` is `"not_found"`       |
| `message`       | The operation, the code and the server's message                                                                |
| `details`       | The server's message alone                                                                                      |
| `statusDetails` | The messages attached to the status, such as `google.rpc.ErrorInfo`, each a `type` name and its encoded `value` |

## API Reference

Full API documentation is generated with [TypeDoc](https://typedoc.org/):

```bash
bun run docs
# Output in docs/
```

## Examples

See the [`examples/`](examples/README.md) directory for runnable examples:

| Example                                                 | Description                    |
| ------------------------------------------------------- | ------------------------------ |
| [`flight-client.ts`](examples/flight-client.ts)         | FlightClient operations        |
| [`flight-sql-client.ts`](examples/flight-sql-client.ts) | FlightSqlClient SQL operations |

```bash
bun run examples/flight-client.ts
```

## Development

### Prerequisites

- [Bun](https://bun.sh/) (recommended), Node.js 22.12+, or [Deno](https://deno.land/)
- [buf](https://buf.build/docs/installation) — required only to regenerate Protocol Buffers bindings
  from `proto/` (`brew install bufbuild/buf/buf`)

### Setup

```bash
bun install
```

### Building

```bash
bun run build
```

### Testing

```bash
bun run test                 # unit tests
bun run test:integration:ci  # integration tests against a server it starts in Docker
bun run test:integration     # integration tests against a server you run
bun run test:coverage        # with coverage report
```

`test:integration:ci` starts the Flight SQL server pinned in
[`docker-compose.test.yaml`](docker-compose.test.yaml) on port 50051, runs the suite and stops the
server again. Set `FLIGHT_PORT` if 50051 is taken.

`test:integration` uses the server at `FLIGHT_HOST`:`FLIGHT_PORT`, `localhost:50051` by default. It
skips every test when that server does not answer; set `FLIGHT_REQUIRED=1` to fail instead. The
suite expects what the pinned server offers with the settings in
[`docker/sagitta.toml`](docker/sagitta.toml):

- the users `admin` (password `admin123`, full access) and `reader` (password `reader123`,
  read-only)
- the tables `test.integers`, `test.strings`, `test.all_types`, `test.nested`, `test.large` and
  `test.empty`, also served as the flights `test/integers` and so on
- the `healthcheck`, `echo` and `error` actions

The transaction tests are skipped on a server that does not support transactions, as the pinned one
does not.

### Linting & Formatting

```bash
bun run lint
bun run format
bun run typecheck
```

### Benchmarks

```bash
bun run bench      # Server benchmarks (requires Flight server)
bun run bench:ipc  # Arrow IPC benchmarks
```

### Bundle size

```bash
bun run build
bun run analyze:bundle           # Fails when a bundle is over bundle-budget.json
bun run analyze:bundle --update  # Accepts the current sizes as the budget
```

## License

Apache-2.0
