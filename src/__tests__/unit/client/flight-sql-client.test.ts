import {
  create,
  type DescMessage,
  fromBinary,
  type MessageInitShape,
  toBinary
} from "@bufbuild/protobuf"
import { anyPack, AnySchema, anyUnpack } from "@bufbuild/protobuf/wkt"
import { type RecordBatch, type Table, tableFromArrays } from "apache-arrow"
import fc from "fast-check"
import { describe, expect, it, vi } from "vitest"

import { FlightDecodeError, FlightError } from "../../../client/errors.js"
import type { FlightClient } from "../../../client/flight-client.js"
import { FlightSqlClient } from "../../../client/flight-sql-client.js"
import { encodeRecordBatchesToFlightData, encodeTableToFlightData } from "../../../client/ipc.js"
import type { CallOptions } from "../../../client/types.js"
import {
  type Action,
  type FlightData,
  type FlightEndpoint,
  type FlightInfo,
  FlightInfoSchema
} from "../../../gen/arrow/flight/Flight_pb.js"
import {
  ActionBeginTransactionRequestSchema,
  ActionBeginTransactionResultSchema,
  ActionClosePreparedStatementRequestSchema,
  ActionCreatePreparedStatementRequestSchema,
  ActionCreatePreparedStatementResultSchema,
  ActionEndTransactionRequest_EndTransaction,
  ActionEndTransactionRequestSchema,
  CommandGetCatalogsSchema,
  CommandGetDbSchemasSchema,
  CommandGetPrimaryKeysSchema,
  CommandGetTablesSchema,
  CommandGetTableTypesSchema,
  CommandPreparedStatementQuerySchema,
  CommandPreparedStatementUpdateSchema,
  CommandStatementQuerySchema,
  CommandStatementUpdateSchema,
  DoPutUpdateResultSchema
} from "../../../gen/arrow/flight/FlightSql_pb.js"
import { collectFlightData } from "../../../testing/index.js"

// Helper to create async iterables for testing
async function* asyncIterable<T>(items: T[]): AsyncIterable<T> {
  for (const item of items) {
    yield await Promise.resolve(item)
  }
}

// Helper to create a test table
function createTestTable(): Table {
  return tableFromArrays({
    id: new Int32Array([1, 2, 3]),
    name: ["Alice", "Bob", "Charlie"]
  })
}

// Helper to create FlightData from a table for mocking
async function createFlightDataArray(): Promise<FlightData[]> {
  const table = createTestTable()
  const flightData: FlightData[] = []
  for await (const data of encodeTableToFlightData(table)) {
    flightData.push(data)
  }
  return flightData
}

// Helper to create a mock FlightInfo with ticket
function createMockFlightInfo(ticketBytes = new Uint8Array([1, 2, 3])): FlightInfo {
  return {
    endpoint: [{ ticket: { ticket: ticketBytes }, location: [] }],
    flightDescriptor: undefined,
    schema: new Uint8Array(),
    totalBytes: 0n,
    totalRecords: 0n,
    ordered: false,
    appMetadata: new Uint8Array()
  } as unknown as FlightInfo
}

// Helper to create a mock prepared statement response
function createMockPreparedStatementResponse(isUpdate?: boolean): { body: Uint8Array } {
  const msg = create(ActionCreatePreparedStatementResultSchema, {
    preparedStatementHandle: new Uint8Array([1, 2, 3, 4]),
    datasetSchema: new Uint8Array([5, 6]),
    parameterSchema: new Uint8Array([7, 8, 9]),
    isUpdate
  })
  return { body: toBinary(AnySchema, anyPack(ActionCreatePreparedStatementResultSchema, msg)) }
}

// Helper to create a mock update result response
function createMockUpdateResult(recordCount: bigint): { appMetadata: Uint8Array } {
  const msg = create(DoPutUpdateResultSchema, { recordCount })
  const result = toBinary(DoPutUpdateResultSchema, msg)
  return { appMetadata: result }
}

// Helper to create a mock transaction response
function createMockTransactionResponse(): { body: Uint8Array } {
  const msg = create(ActionBeginTransactionResultSchema, {
    transactionId: new Uint8Array([10, 20, 30, 40])
  })
  return { body: toBinary(AnySchema, anyPack(ActionBeginTransactionResultSchema, msg)) }
}

// Create mock FlightClient factory
function createMockFlightClient(overrides: Partial<FlightClient> = {}): FlightClient {
  const client = {
    url: "https://flight.example.com:8815",
    closed: false,
    authenticated: false,
    getFlightInfo: vi.fn(),
    pollFlightInfo: vi.fn(),
    getSchema: vi.fn(),
    listFlights: vi.fn(),
    listActions: vi.fn(),
    doAction: vi.fn(),
    doGet: vi.fn(),
    doPut: vi.fn(),
    authenticate: vi.fn(),
    handshake: vi.fn(),
    close: vi.fn(),
    async *fetchEndpoint({ ticket }: FlightEndpoint, options?: CallOptions) {
      if (ticket !== undefined) {
        yield* client.doGet(ticket, options)
      }
    },
    ...overrides
  } as unknown as FlightClient
  return client
}

describe("FlightSqlClient", () => {
  describe("constructor", () => {
    it("creates client with FlightClient instance", () => {
      const mockFlight = createMockFlightClient()
      const client = new FlightSqlClient(mockFlight)

      expect(client).toBeInstanceOf(FlightSqlClient)
      expect(client.flight).toBe(mockFlight)
    })

    it("creates client with options (creates internal FlightClient)", () => {
      // This test verifies the options path still works
      const client = new FlightSqlClient({ url: "https://flight.example.com:8815" })
      expect(client).toBeInstanceOf(FlightSqlClient)
      expect(client.url).toBe("https://flight.example.com:8815")
    })
  })

  describe("flight getter", () => {
    it("returns the underlying FlightClient", () => {
      const mockFlight = createMockFlightClient()
      const client = new FlightSqlClient(mockFlight)

      expect(client.flight).toBe(mockFlight)
    })
  })

  describe("url getter", () => {
    it("returns the configured URL", () => {
      const mockFlight = createMockFlightClient({ url: "https://flight.example.com:8815" })
      const client = new FlightSqlClient(mockFlight)

      expect(client.url).toBe("https://flight.example.com:8815")
    })
  })

  describe("closed getter", () => {
    it("returns false initially", () => {
      const mockFlight = createMockFlightClient({ closed: false })
      const client = new FlightSqlClient(mockFlight)

      expect(client.closed).toBe(false)
    })

    it("returns true when underlying client is closed", () => {
      const mockFlight = createMockFlightClient({ closed: true })
      const client = new FlightSqlClient(mockFlight)

      expect(client.closed).toBe(true)
    })
  })

  describe("close", () => {
    it("delegates to underlying FlightClient", () => {
      const mockClose = vi.fn()
      const mockFlight = createMockFlightClient({ close: mockClose })
      const client = new FlightSqlClient(mockFlight)

      client.close()

      expect(mockClose).toHaveBeenCalled()
    })
  })

  describe("authenticate", () => {
    it("delegates to underlying FlightClient", async () => {
      const mockAuthenticate = vi.fn().mockResolvedValue("token123")
      const mockFlight = createMockFlightClient({ authenticate: mockAuthenticate })
      const client = new FlightSqlClient(mockFlight)

      const result = await client.authenticate()

      expect(result).toBe("token123")
      expect(mockAuthenticate).toHaveBeenCalled()
    })
  })

  describe("getQueryInfo", () => {
    it("returns the FlightInfo, passing on the call options", async () => {
      const mockFlightInfo = {
        endpoint: [{ ticket: { ticket: new Uint8Array() } }]
      }
      const mockGetFlightInfo = vi.fn().mockResolvedValue(mockFlightInfo)
      const mockFlight = createMockFlightClient({ getFlightInfo: mockGetFlightInfo })
      const client = new FlightSqlClient(mockFlight)

      const { signal } = new AbortController()
      const info = await client.getQueryInfo("SELECT * FROM users", { signal })

      expect(mockGetFlightInfo).toHaveBeenCalledWith(expect.anything(), { signal })
      expect(info).toEqual(mockFlightInfo)
    })
  })

  describe("queryStream", () => {
    it("fetches FlightInfo and streams data from endpoints", async () => {
      const mockFlightData = { dataHeader: new Uint8Array([1]), dataBody: new Uint8Array([2]) }
      const mockFlightInfo = {
        endpoint: [{ ticket: { ticket: new Uint8Array([1, 2, 3]) } }],
        schema: new Uint8Array()
      }
      const mockGetFlightInfo = vi.fn().mockResolvedValue(mockFlightInfo)
      const mockDoGet = vi.fn().mockReturnValue(asyncIterable([mockFlightData]))
      const mockFlight = createMockFlightClient({
        getFlightInfo: mockGetFlightInfo,
        doGet: mockDoGet
      })
      const client = new FlightSqlClient(mockFlight)

      const { signal } = new AbortController()
      const dataMessages: unknown[] = []
      for await (const data of client.queryStream("SELECT * FROM users", { signal })) {
        dataMessages.push(data)
      }

      expect(mockGetFlightInfo).toHaveBeenCalledWith(expect.anything(), { signal })
      expect(mockDoGet).toHaveBeenCalledWith({ ticket: new Uint8Array([1, 2, 3]) }, { signal })
      expect(dataMessages).toHaveLength(1)
      expect(dataMessages[0]).toEqual(mockFlightData)
    })

    it("handles multiple endpoints", async () => {
      const mockFlightData1 = { dataHeader: new Uint8Array([1]) }
      const mockFlightData2 = { dataHeader: new Uint8Array([2]) }
      const mockFlightInfo = {
        endpoint: [
          { ticket: { ticket: new Uint8Array([1]) } },
          { ticket: { ticket: new Uint8Array([2]) } }
        ]
      }
      const mockGetFlightInfo = vi.fn().mockResolvedValue(mockFlightInfo)
      const mockDoGet = vi
        .fn()
        .mockReturnValueOnce(asyncIterable([mockFlightData1]))
        .mockReturnValueOnce(asyncIterable([mockFlightData2]))
      const mockFlight = createMockFlightClient({
        getFlightInfo: mockGetFlightInfo,
        doGet: mockDoGet
      })
      const client = new FlightSqlClient(mockFlight)

      const dataMessages: unknown[] = []
      for await (const data of client.queryStream("SELECT * FROM users")) {
        dataMessages.push(data)
      }

      expect(mockDoGet).toHaveBeenCalledTimes(2)
      expect(dataMessages).toHaveLength(2)
    })

    it("skips endpoints without tickets", async () => {
      const mockFlightData = { dataHeader: new Uint8Array([1]) }
      const mockFlightInfo = {
        endpoint: [
          { ticket: undefined },
          { ticket: { ticket: new Uint8Array([1]) } },
          { ticket: undefined }
        ]
      }
      const mockGetFlightInfo = vi.fn().mockResolvedValue(mockFlightInfo)
      const mockDoGet = vi.fn().mockReturnValue(asyncIterable([mockFlightData]))
      const mockFlight = createMockFlightClient({
        getFlightInfo: mockGetFlightInfo,
        doGet: mockDoGet
      })
      const client = new FlightSqlClient(mockFlight)

      for await (const _ of client.queryStream("SELECT * FROM users")) {
        // consume stream
      }

      expect(mockDoGet).toHaveBeenCalledTimes(1)
    })
  })

  describe("query", () => {
    it("returns a Table from decoded FlightData", async () => {
      const flightData = await createFlightDataArray()
      const mockFlightInfo = createMockFlightInfo()
      const mockGetFlightInfo = vi.fn().mockResolvedValue(mockFlightInfo)
      const mockDoGet = vi.fn().mockReturnValue(asyncIterable(flightData))
      const mockFlight = createMockFlightClient({
        getFlightInfo: mockGetFlightInfo,
        doGet: mockDoGet
      })
      const client = new FlightSqlClient(mockFlight)

      const table = await client.query("SELECT * FROM users")

      expect(mockGetFlightInfo).toHaveBeenCalled()
      expect(mockDoGet).toHaveBeenCalled()
      expect(table.numCols).toBe(2)
      expect(table.numRows).toBe(3)
      expect(table.schema.fields[0].name).toBe("id")
      expect(table.schema.fields[1].name).toBe("name")
    })
  })

  describe("queryBatches", () => {
    it("yields RecordBatches from decoded FlightData", async () => {
      const flightData = await createFlightDataArray()
      const mockFlightInfo = createMockFlightInfo()
      const mockGetFlightInfo = vi.fn().mockResolvedValue(mockFlightInfo)
      const mockDoGet = vi.fn().mockReturnValue(asyncIterable(flightData))
      const mockFlight = createMockFlightClient({
        getFlightInfo: mockGetFlightInfo,
        doGet: mockDoGet
      })
      const client = new FlightSqlClient(mockFlight)

      const batches = []
      for await (const batch of client.queryBatches("SELECT * FROM users")) {
        batches.push(batch)
      }

      expect(mockGetFlightInfo).toHaveBeenCalled()
      expect(mockDoGet).toHaveBeenCalled()
      expect(batches.length).toBeGreaterThan(0)
      expect(batches[0].schema.fields[0].name).toBe("id")
    })
  })

  describe("an empty result", () => {
    const { schema } = tableFromArrays({ id: new Int32Array(), total: new Float64Array() })

    async function infoWith(endpoints: number): Promise<FlightInfo> {
      const [{ dataHeader }] = await collectFlightData(encodeRecordBatchesToFlightData([], schema))
      return create(FlightInfoSchema, {
        // A schema message goes in FlightInfo with its length prefix; the decoder also takes it bare
        schema: dataHeader,
        endpoint: Array.from({ length: endpoints }, () => ({
          ticket: { ticket: new Uint8Array() }
        }))
      })
    }

    const reads: [string, (client: FlightSqlClient) => Promise<Table>][] = [
      ["query", async (client) => client.query("SELECT 1 WHERE false")],
      [
        "executePrepared",
        async (client) =>
          client.executePrepared({
            handle: new Uint8Array([1]),
            datasetSchema: new Uint8Array(),
            parameterSchema: new Uint8Array()
          })
      ],
      ["getCatalogs", async (client) => client.getCatalogs()]
    ]

    it.each(
      reads.flatMap(([name, read]) => [0, 1].map((endpoints) => ({ name, endpoints, read })))
    )("is an empty table from $name with $endpoints endpoints", async ({ endpoints, read }) => {
      const client = new FlightSqlClient(
        createMockFlightClient({
          getFlightInfo: vi.fn().mockResolvedValue(await infoWith(endpoints)),
          doGet: vi.fn(() => asyncIterable([]))
        })
      )
      const table = await read(client)
      expect(table.numRows).toBe(0)
      expect(table.schema.fields.map(String)).toEqual(schema.fields.map(String))
    })

    it.each(reads)("from %s is refused when the stream has other columns", async (_name, read) => {
      const rows = tableFromArrays({ other: new Int32Array([1]) })
      const client = new FlightSqlClient(
        createMockFlightClient({
          getFlightInfo: vi.fn().mockResolvedValue(await infoWith(1)),
          doGet: vi.fn(() => encodeTableToFlightData(rows))
        })
      )
      await expect(read(client)).rejects.toBeInstanceOf(FlightDecodeError)
    })

    it("keeps rows whose FlightInfo has a schema that does not decode", async () => {
      const rows = tableFromArrays({ id: new Int32Array([1]) })
      const client = new FlightSqlClient(
        createMockFlightClient({
          getFlightInfo: vi.fn().mockResolvedValue(
            create(FlightInfoSchema, {
              schema: new Uint8Array(64).fill(7),
              endpoint: [{ ticket: { ticket: new Uint8Array() } }]
            })
          ),
          doGet: vi.fn(() => encodeTableToFlightData(rows))
        })
      )
      expect((await client.query("SELECT 1")).numRows).toBe(1)
    })
  })

  describe("executeUpdate", () => {
    it("calls doPut and returns unknown count when the server sends no result", async () => {
      const mockDoPut = vi.fn().mockReturnValue(asyncIterable([]))
      const mockFlight = createMockFlightClient({ doPut: mockDoPut })
      const client = new FlightSqlClient(mockFlight)

      const result = await client.executeUpdate("DELETE FROM users WHERE inactive = true")

      expect(mockDoPut).toHaveBeenCalled()
      expect(result.recordCount).toBe(-1n)
    })

    it("returns record count when metadata present", async () => {
      const mockUpdateResult = createMockUpdateResult(15n)
      const mockDoPut = vi.fn().mockReturnValue(asyncIterable([mockUpdateResult]))
      const mockFlight = createMockFlightClient({ doPut: mockDoPut })
      const client = new FlightSqlClient(mockFlight)

      const result = await client.executeUpdate("INSERT INTO users VALUES (1, 'test')")

      expect(mockDoPut).toHaveBeenCalled()
      expect(result.recordCount).toBe(15n)
    })
  })

  describe("prepare", () => {
    it("throws when no response received", async () => {
      const mockDoAction = vi.fn().mockReturnValue(asyncIterable([]))
      const mockFlight = createMockFlightClient({ doAction: mockDoAction })
      const client = new FlightSqlClient(mockFlight)

      await expect(client.prepare("SELECT * FROM users")).rejects.toThrow(FlightError)
      await expect(client.prepare("SELECT * FROM users")).rejects.toThrow(
        "failed to create prepared statement"
      )
    })

    it("returns PreparedStatement on success", async () => {
      const mockResponse = createMockPreparedStatementResponse()
      const mockDoAction = vi.fn().mockReturnValue(asyncIterable([mockResponse]))
      const mockFlight = createMockFlightClient({ doAction: mockDoAction })
      const client = new FlightSqlClient(mockFlight)

      const stmt = await client.prepare("SELECT * FROM users WHERE id = ?")

      expect(stmt.handle).toEqual(new Uint8Array([1, 2, 3, 4]))
      expect(stmt.datasetSchema).toEqual(new Uint8Array([5, 6]))
      expect(stmt.parameterSchema).toEqual(new Uint8Array([7, 8, 9]))
      expect(stmt.isUpdate).toBeUndefined()
      expect("isUpdate" in stmt).toBe(false)
    })

    it.each([true, false])("returns the server's isUpdate hint %s", async (isUpdate) => {
      const mockDoAction = vi
        .fn()
        .mockReturnValue(asyncIterable([createMockPreparedStatementResponse(isUpdate)]))
      const client = new FlightSqlClient(createMockFlightClient({ doAction: mockDoAction }))

      const stmt = await client.prepare("DELETE FROM users WHERE id = ?")

      expect(stmt.isUpdate).toBe(isUpdate)
    })
  })

  describe("executePrepared", () => {
    it("returns a Table from decoded FlightData", async () => {
      const flightData = await createFlightDataArray()
      const mockFlightInfo = createMockFlightInfo()
      const mockGetFlightInfo = vi.fn().mockResolvedValue(mockFlightInfo)
      const mockDoGet = vi.fn().mockReturnValue(asyncIterable(flightData))
      const mockFlight = createMockFlightClient({
        getFlightInfo: mockGetFlightInfo,
        doGet: mockDoGet
      })
      const client = new FlightSqlClient(mockFlight)

      const stmt = {
        handle: new Uint8Array([1, 2, 3]),
        datasetSchema: new Uint8Array(),
        parameterSchema: new Uint8Array()
      }

      const table = await client.executePrepared(stmt)

      expect(mockGetFlightInfo).toHaveBeenCalled()
      expect(mockDoGet).toHaveBeenCalled()
      expect(table.numCols).toBe(2)
      expect(table.numRows).toBe(3)
    })
  })

  describe("executePreparedStream", () => {
    it("yields FlightData from endpoints", async () => {
      const flightData = await createFlightDataArray()
      const mockFlightInfo = createMockFlightInfo()
      const mockGetFlightInfo = vi.fn().mockResolvedValue(mockFlightInfo)
      const mockDoGet = vi.fn().mockReturnValue(asyncIterable(flightData))
      const mockFlight = createMockFlightClient({
        getFlightInfo: mockGetFlightInfo,
        doGet: mockDoGet
      })
      const client = new FlightSqlClient(mockFlight)

      const stmt = {
        handle: new Uint8Array([1, 2, 3]),
        datasetSchema: new Uint8Array(),
        parameterSchema: new Uint8Array()
      }

      const dataMessages = []
      for await (const data of client.executePreparedStream(stmt)) {
        dataMessages.push(data)
      }

      expect(mockGetFlightInfo).toHaveBeenCalled()
      expect(mockDoGet).toHaveBeenCalled()
      expect(dataMessages.length).toBeGreaterThan(0)
    })

    it("skips endpoints without tickets", async () => {
      const flightData = await createFlightDataArray()
      const mockFlightInfo = {
        endpoint: [{ ticket: undefined }, { ticket: { ticket: new Uint8Array([1, 2, 3]) } }]
      }
      const mockGetFlightInfo = vi.fn().mockResolvedValue(mockFlightInfo)
      const mockDoGet = vi.fn().mockReturnValue(asyncIterable(flightData))
      const mockFlight = createMockFlightClient({
        getFlightInfo: mockGetFlightInfo,
        doGet: mockDoGet
      })
      const client = new FlightSqlClient(mockFlight)

      const stmt = {
        handle: new Uint8Array([1, 2, 3]),
        datasetSchema: new Uint8Array(),
        parameterSchema: new Uint8Array()
      }

      const dataMessages = []
      for await (const data of client.executePreparedStream(stmt)) {
        dataMessages.push(data)
      }

      // Should only call doGet once (skip the endpoint without ticket)
      expect(mockDoGet).toHaveBeenCalledTimes(1)
    })
  })

  describe("executePreparedUpdate", () => {
    it("returns record count when metadata present", async () => {
      const mockUpdateResult = createMockUpdateResult(42n)
      const mockDoPut = vi.fn().mockReturnValue(asyncIterable([mockUpdateResult]))
      const mockFlight = createMockFlightClient({ doPut: mockDoPut })
      const client = new FlightSqlClient(mockFlight)

      const stmt = {
        handle: new Uint8Array([1, 2, 3]),
        datasetSchema: new Uint8Array(),
        parameterSchema: new Uint8Array()
      }

      const result = await client.executePreparedUpdate(stmt)

      expect(mockDoPut).toHaveBeenCalled()
      expect(result.recordCount).toBe(42n)
    })

    it("sends parameters when provided and consumes stream", async () => {
      const mockUpdateResult = createMockUpdateResult(5n)
      // Create a mock doPut that actually consumes the input stream
      const mockDoPut = vi.fn().mockImplementation(async function* (stream) {
        // Consume all FlightData from the stream to exercise withDescriptor path
        for await (const _ of stream) {
          // Consuming items
        }
        yield mockUpdateResult
      })
      const mockFlight = createMockFlightClient({ doPut: mockDoPut })
      const client = new FlightSqlClient(mockFlight)

      const stmt = {
        handle: new Uint8Array([1, 2, 3]),
        datasetSchema: new Uint8Array(),
        parameterSchema: new Uint8Array()
      }

      // Create parameter batches using async iterable with multiple batches
      // This exercises the withDescriptor generator path
      const paramTable1 = tableFromArrays({ id: new Int32Array([1, 2, 3]) })
      const paramTable2 = tableFromArrays({ id: new Int32Array([4, 5]) })
      async function* asyncParams(): AsyncGenerator<RecordBatch> {
        for (const batch of paramTable1.batches) {
          yield await Promise.resolve(batch)
        }
        for (const batch of paramTable2.batches) {
          yield await Promise.resolve(batch)
        }
      }

      const result = await client.executePreparedUpdate(stmt, asyncParams())

      expect(mockDoPut).toHaveBeenCalled()
      expect(result.recordCount).toBe(5n)
    })

    it("sends parameters from synchronous iterable", async () => {
      const mockUpdateResult = createMockUpdateResult(7n)
      const mockDoPut = vi.fn().mockReturnValue(asyncIterable([mockUpdateResult]))
      const mockFlight = createMockFlightClient({ doPut: mockDoPut })
      const client = new FlightSqlClient(mockFlight)

      const stmt = {
        handle: new Uint8Array([1, 2, 3]),
        datasetSchema: new Uint8Array(),
        parameterSchema: new Uint8Array()
      }

      // Create parameter batches from array (sync iterable)
      const paramTable = createTestTable()
      const params = paramTable.batches

      const result = await client.executePreparedUpdate(stmt, params)

      expect(mockDoPut).toHaveBeenCalled()
      expect(result.recordCount).toBe(7n)
    })

    it("rejects parameter batches of mixed schemas before opening the DoPut", async () => {
      const mockDoPut = vi.fn()
      const client = new FlightSqlClient(createMockFlightClient({ doPut: mockDoPut }))
      const stmt = {
        handle: new Uint8Array([1, 2, 3]),
        datasetSchema: new Uint8Array(),
        parameterSchema: new Uint8Array()
      }
      const [first] = createTestTable().batches
      const [other] = tableFromArrays({ name: ["a"] }).batches

      await expect(client.executePreparedUpdate(stmt, [first, other])).rejects.toThrow(
        "record batch 1 does not match the schema"
      )
      expect(mockDoPut).not.toHaveBeenCalled()
    })

    it("sends each lazy parameter batch before reading the next", async () => {
      const events: string[] = []
      const mockDoPut = vi.fn().mockImplementation(async function* (
        stream: AsyncIterable<FlightData>
      ) {
        for await (const _ of stream) {
          events.push("send")
        }
        yield createMockUpdateResult(6n)
      })
      const client = new FlightSqlClient(createMockFlightClient({ doPut: mockDoPut }))
      const [batch] = tableFromArrays({ id: new Int32Array([1, 2, 3]) }).batches
      async function* parameters(): AsyncGenerator<RecordBatch> {
        events.push("read")
        yield await Promise.resolve(batch)
        events.push("read")
        yield batch
      }
      const stmt = {
        handle: new Uint8Array([1]),
        datasetSchema: new Uint8Array(),
        parameterSchema: new Uint8Array()
      }

      expect(await client.executePreparedUpdate(stmt, parameters())).toEqual({ recordCount: 6n })
      // The first read is for the schema
      expect(events).toEqual(["read", "send", "send", "read", "send"])
    })

    it("sends only a descriptor for a lazy source with no batches", async () => {
      const mockDoPut = vi.fn().mockReturnValue(asyncIterable([createMockUpdateResult(1n)]))
      const client = new FlightSqlClient(createMockFlightClient({ doPut: mockDoPut }))
      const stmt = {
        handle: new Uint8Array([1]),
        datasetSchema: new Uint8Array(),
        parameterSchema: new Uint8Array()
      }
      expect(await client.executePreparedUpdate(stmt, asyncIterable([]))).toEqual({
        recordCount: 1n
      })
    })

    it("handles empty parameters array", async () => {
      const mockUpdateResult = createMockUpdateResult(10n)
      const mockDoPut = vi.fn().mockReturnValue(asyncIterable([mockUpdateResult]))
      const mockFlight = createMockFlightClient({ doPut: mockDoPut })
      const client = new FlightSqlClient(mockFlight)

      const stmt = {
        handle: new Uint8Array([1, 2, 3]),
        datasetSchema: new Uint8Array(),
        parameterSchema: new Uint8Array()
      }

      // Pass empty array - should still work but use empty stream
      const result = await client.executePreparedUpdate(stmt, [])

      expect(mockDoPut).toHaveBeenCalled()
      expect(result.recordCount).toBe(10n)
    })

    it("splits parameter batches under maxFlightDataBytes", async () => {
      const sizes: number[] = []
      let descriptors = 0
      const mockDoPut = vi.fn(async function* (stream: AsyncIterable<FlightData>) {
        for await (const message of stream) {
          sizes.push(message.dataHeader.length + message.dataBody.length)
          if (message.flightDescriptor !== undefined) {
            descriptors++
          }
        }
        yield createMockUpdateResult(4000n)
      })
      const client = new FlightSqlClient(
        createMockFlightClient({ doPut: mockDoPut as unknown as FlightClient["doPut"] })
      )
      const stmt = {
        handle: new Uint8Array([1, 2, 3]),
        datasetSchema: new Uint8Array(),
        parameterSchema: new Uint8Array()
      }
      const params = tableFromArrays({
        n: Float64Array.from({ length: 4000 }, (_, i) => i)
      })

      const result = await client.executePreparedUpdate(stmt, params.batches, {
        maxFlightDataBytes: 4096
      })

      expect(result.recordCount).toBe(4000n)
      expect(descriptors).toBe(1)
      expect(sizes.length).toBeGreaterThan(8)
      expect(Math.max(...sizes)).toBeLessThanOrEqual(4096)
    })
  })

  describe("beginTransaction", () => {
    it("throws when no response received", async () => {
      const mockDoAction = vi.fn().mockReturnValue(asyncIterable([]))
      const mockFlight = createMockFlightClient({ doAction: mockDoAction })
      const client = new FlightSqlClient(mockFlight)

      await expect(client.beginTransaction()).rejects.toThrow(FlightError)
      await expect(client.beginTransaction()).rejects.toThrow("failed to begin transaction")
    })

    it("returns transaction on success", async () => {
      const mockResponse = createMockTransactionResponse()
      const mockDoAction = vi.fn().mockReturnValue(asyncIterable([mockResponse]))
      const mockFlight = createMockFlightClient({ doAction: mockDoAction })
      const client = new FlightSqlClient(mockFlight)

      const txn = await client.beginTransaction()

      expect(txn.id).toEqual(new Uint8Array([10, 20, 30, 40]))
    })
  })

  describe("getCatalogs", () => {
    it("returns a Table on success", async () => {
      const flightData = await createFlightDataArray()
      const mockFlightInfo = createMockFlightInfo()
      const mockGetFlightInfo = vi.fn().mockResolvedValue(mockFlightInfo)
      const mockDoGet = vi.fn().mockReturnValue(asyncIterable(flightData))
      const mockFlight = createMockFlightClient({
        getFlightInfo: mockGetFlightInfo,
        doGet: mockDoGet
      })
      const client = new FlightSqlClient(mockFlight)

      const table = await client.getCatalogs()

      expect(mockGetFlightInfo).toHaveBeenCalled()
      expect(mockDoGet).toHaveBeenCalled()
      expect(table.numCols).toBeGreaterThan(0)
    })

    it("skips endpoints without tickets", async () => {
      const flightData = await createFlightDataArray()
      const mockFlightInfo = {
        endpoint: [{ ticket: undefined }, { ticket: { ticket: new Uint8Array([1, 2, 3]) } }]
      }
      const mockGetFlightInfo = vi.fn().mockResolvedValue(mockFlightInfo)
      const mockDoGet = vi.fn().mockReturnValue(asyncIterable(flightData))
      const mockFlight = createMockFlightClient({
        getFlightInfo: mockGetFlightInfo,
        doGet: mockDoGet
      })
      const client = new FlightSqlClient(mockFlight)

      const table = await client.getCatalogs()

      // Should only call doGet once (skipping the endpoint without ticket)
      expect(mockDoGet).toHaveBeenCalledTimes(1)
      expect(table.numCols).toBeGreaterThan(0)
    })
  })

  describe("the command the server receives", () => {
    const query = `SELECT '${"long enough for a two-byte length ".repeat(5)}'`
    const transactionId = new Uint8Array([7, 7])
    const handle = new Uint8Array([1, 2])
    const statement = {
      handle,
      datasetSchema: new Uint8Array(),
      parameterSchema: new Uint8Array()
    }

    /** One call: the RPC or action it makes, and the command it packs in an Any. */
    function command<T extends DescMessage>(
      name: string,
      call: (client: FlightSqlClient) => unknown,
      via: string,
      schema: T,
      fields: MessageInitShape<T>
    ): [string, (client: FlightSqlClient) => unknown, string, DescMessage, unknown] {
      return [name, call, via, schema, create(schema, fields)]
    }

    it.each([
      command(
        "getQueryInfo",
        async (c) => c.getQueryInfo(query, { transactionId }),
        "getFlightInfo",
        CommandStatementQuerySchema,
        { query, transactionId }
      ),
      command("query", async (c) => c.query(query), "getFlightInfo", CommandStatementQuerySchema, {
        query
      }),
      command(
        "query in a transaction",
        async (c) => c.query(query, { transactionId }),
        "getFlightInfo",
        CommandStatementQuerySchema,
        { query, transactionId }
      ),
      command(
        "executeUpdate",
        async (c) => c.executeUpdate(query),
        "doPut",
        CommandStatementUpdateSchema,
        { query }
      ),
      command(
        "executeUpdate in a transaction",
        async (c) => c.executeUpdate(query, { transactionId }),
        "doPut",
        CommandStatementUpdateSchema,
        { query, transactionId }
      ),
      command(
        "prepare",
        async (c) => c.prepare(query),
        "CreatePreparedStatement",
        ActionCreatePreparedStatementRequestSchema,
        { query }
      ),
      command(
        "prepare in a transaction",
        async (c) => c.prepare(query, transactionId),
        "CreatePreparedStatement",
        ActionCreatePreparedStatementRequestSchema,
        { query, transactionId }
      ),
      command(
        "executePrepared",
        async (c) => c.executePrepared(statement),
        "getFlightInfo",
        CommandPreparedStatementQuerySchema,
        { preparedStatementHandle: handle }
      ),
      command(
        "executePreparedUpdate",
        async (c) => c.executePreparedUpdate(statement),
        "doPut",
        CommandPreparedStatementUpdateSchema,
        { preparedStatementHandle: handle }
      ),
      command(
        "closePreparedStatement",
        async (c) => c.closePreparedStatement(statement),
        "ClosePreparedStatement",
        ActionClosePreparedStatementRequestSchema,
        { preparedStatementHandle: handle }
      ),
      command(
        "beginTransaction",
        async (c) => c.beginTransaction(),
        "BeginTransaction",
        ActionBeginTransactionRequestSchema,
        {}
      ),
      command(
        "commit",
        async (c) => c.commit({ id: transactionId }),
        "EndTransaction",
        ActionEndTransactionRequestSchema,
        { transactionId, action: ActionEndTransactionRequest_EndTransaction.COMMIT }
      ),
      command(
        "rollback",
        async (c) => c.rollback({ id: transactionId }),
        "EndTransaction",
        ActionEndTransactionRequestSchema,
        { transactionId, action: ActionEndTransactionRequest_EndTransaction.ROLLBACK }
      ),
      command(
        "getCatalogs",
        async (c) => c.getCatalogs(),
        "getFlightInfo",
        CommandGetCatalogsSchema,
        {}
      ),
      command(
        "getDbSchemas",
        async (c) => c.getDbSchemas({ catalog: "c", dbSchemaFilterPattern: "s%" }),
        "getFlightInfo",
        CommandGetDbSchemasSchema,
        { catalog: "c", dbSchemaFilterPattern: "s%" }
      ),
      command(
        "getTables",
        async (c) =>
          c.getTables({
            catalog: "c",
            dbSchemaFilterPattern: "s%",
            tableNameFilterPattern: "t%",
            tableTypes: ["TABLE", "VIEW"],
            includeSchema: true
          }),
        "getFlightInfo",
        CommandGetTablesSchema,
        {
          catalog: "c",
          dbSchemaFilterPattern: "s%",
          tableNameFilterPattern: "t%",
          tableTypes: ["TABLE", "VIEW"],
          includeSchema: true
        }
      ),
      command(
        "getTableTypes",
        async (c) => c.getTableTypes(),
        "getFlightInfo",
        CommandGetTableTypesSchema,
        {}
      ),
      command(
        "getPrimaryKeys",
        async (c) => c.getPrimaryKeys("t", { catalog: "c", dbSchema: "s" }),
        "getFlightInfo",
        CommandGetPrimaryKeysSchema,
        { table: "t", catalog: "c", dbSchema: "s" }
      )
    ])("of %s is the one named, with its arguments", async (_name, call, via, schema, expected) => {
      const sent: [via: string, bytes: Uint8Array | undefined][] = []
      const client = new FlightSqlClient(
        createMockFlightClient({
          getFlightInfo: vi.fn().mockImplementation(async ({ cmd }: { cmd: Uint8Array }) => {
            sent.push(["getFlightInfo", cmd])
            return Promise.reject(new Error("stop"))
          }),
          doPut: vi.fn().mockImplementation(async function* (data: AsyncIterable<FlightData>) {
            for await (const { flightDescriptor } of data) {
              sent.push(["doPut", flightDescriptor?.cmd])
            }
            yield* []
          }),
          doAction: vi.fn().mockImplementation(({ type, body }: Action) => {
            sent.push([type, body])
            return asyncIterable([])
          })
        })
      )

      // Some calls reject for want of an answer, which is not what is tested here
      await Promise.resolve(call(client)).catch(() => undefined)

      expect(sent).toHaveLength(1)
      const [[sentVia, bytes]] = sent
      expect(sentVia).toBe(via)
      expect(anyUnpack(fromBinary(AnySchema, bytes ?? new Uint8Array()), schema)).toEqual(expected)
    })
  })

  // qualithm/pm#5305: Any envelopes go through @bufbuild/protobuf, not a hand-written parser.
  describe("Any envelope", () => {
    /** The encoding the hand-written packAny produced, for checking the wire stays the same. */
    function legacyPackAny(typeName: string, data: Uint8Array): Uint8Array {
      const varint = (value: number): number[] => {
        const out: number[] = []
        while (value >= 0x80) {
          out.push((value & 0x7f) | 0x80)
          value >>>= 7
        }
        out.push(value)
        return out
      }
      const url = new TextEncoder().encode(
        `type.googleapis.com/arrow.flight.protocol.sql.${typeName}`
      )
      return new Uint8Array([
        0x0a,
        ...varint(url.length),
        ...url,
        0x12,
        ...varint(data.length),
        ...data
      ])
    }

    const MALFORMED = new Uint8Array([0x0a, 0xfa, 0xff, 0xff, 0xff, 0x0f])

    const withActionBody = (body: Uint8Array): FlightSqlClient =>
      new FlightSqlClient(
        createMockFlightClient({
          doAction: vi.fn().mockReturnValue(asyncIterable([{ body }]))
        })
      )

    it("encodes a query command exactly as before", async () => {
      const mockGetFlightInfo = vi.fn().mockResolvedValue({ endpoint: [] })
      const client = new FlightSqlClient(
        createMockFlightClient({ getFlightInfo: mockGetFlightInfo })
      )

      await client.getQueryInfo("SELECT 1")

      const sent = (mockGetFlightInfo.mock.calls[0]?.[0] as { cmd: Uint8Array }).cmd
      const expected = legacyPackAny(
        "CommandStatementQuery",
        toBinary(
          CommandStatementQuerySchema,
          create(CommandStatementQuerySchema, { query: "SELECT 1" })
        )
      )
      expect(sent).toEqual(expected)
    })

    it("encodes an action request exactly as before", async () => {
      const mockDoAction = vi
        .fn()
        .mockReturnValue(asyncIterable([createMockPreparedStatementResponse()]))
      const client = new FlightSqlClient(createMockFlightClient({ doAction: mockDoAction }))

      await client.prepare("SELECT 1")

      const sent = (mockDoAction.mock.calls[0]?.[0] as { body: Uint8Array }).body
      const expected = legacyPackAny(
        "ActionCreatePreparedStatementRequest",
        toBinary(
          ActionCreatePreparedStatementRequestSchema,
          create(ActionCreatePreparedStatementRequestSchema, { query: "SELECT 1" })
        )
      )
      expect(sent).toEqual(expected)
    })

    it("encodes an empty action request as the same Any as before", async () => {
      const mockDoAction = vi.fn().mockReturnValue(asyncIterable([createMockTransactionResponse()]))
      const client = new FlightSqlClient(createMockFlightClient({ doAction: mockDoAction }))

      await client.beginTransaction()

      // The old encoder wrote an empty value field; protobuf omits it, and both decode alike.
      const sent = (mockDoAction.mock.calls[0]?.[0] as { body: Uint8Array }).body
      const legacy = legacyPackAny("ActionBeginTransactionRequest", new Uint8Array())
      expect(fromBinary(AnySchema, sent)).toEqual(fromBinary(AnySchema, legacy))
    })

    it("rejects a malformed prepare result with FlightDecodeError", async () => {
      await expect(withActionBody(MALFORMED).prepare("SELECT 1")).rejects.toBeInstanceOf(
        FlightDecodeError
      )
    })

    it("rejects a malformed beginTransaction result with FlightDecodeError", async () => {
      await expect(withActionBody(MALFORMED).beginTransaction()).rejects.toBeInstanceOf(
        FlightDecodeError
      )
    })

    it("rejects a result Any that holds another message type", async () => {
      const body = toBinary(
        AnySchema,
        anyPack(
          ActionBeginTransactionResultSchema,
          create(ActionBeginTransactionResultSchema, { transactionId: new Uint8Array([1]) })
        )
      )

      const error = await withActionBody(body)
        .prepare("SELECT 1")
        .catch((e: unknown) => e)

      expect(error).toBeInstanceOf(FlightDecodeError)
      expect((error as Error).message).toBe(
        'expected a arrow.flight.protocol.sql.ActionCreatePreparedStatementResult result, got "type.googleapis.com/arrow.flight.protocol.sql.ActionBeginTransactionResult"'
      )
    })

    it("decodes a prepare result a server sent without an Any", async () => {
      const bare = create(ActionCreatePreparedStatementResultSchema, {
        preparedStatementHandle: new TextEncoder().encode("handle"),
        datasetSchema: new Uint8Array([5, 6]),
        parameterSchema: new Uint8Array([7, 8, 9])
      })
      const body = toBinary(ActionCreatePreparedStatementResultSchema, bare)

      const statement = await withActionBody(body).prepare("SELECT 1")

      expect(statement.handle).toEqual(new TextEncoder().encode("handle"))
      expect(statement.datasetSchema).toEqual(new Uint8Array([5, 6]))
      expect(statement.parameterSchema).toEqual(new Uint8Array([7, 8, 9]))
    })

    it("decodes a prepare result wrapped in an Any", async () => {
      const result = create(ActionCreatePreparedStatementResultSchema, {
        preparedStatementHandle: new TextEncoder().encode("handle"),
        datasetSchema: new Uint8Array([5, 6]),
        parameterSchema: new Uint8Array([7, 8, 9])
      })
      const body = toBinary(AnySchema, anyPack(ActionCreatePreparedStatementResultSchema, result))

      const statement = await withActionBody(body).prepare("SELECT 1")

      expect(statement.handle).toEqual(new TextEncoder().encode("handle"))
      expect(statement.datasetSchema).toEqual(new Uint8Array([5, 6]))
    })

    it("decodes a beginTransaction result a server sent without an Any", async () => {
      const bare = create(ActionBeginTransactionResultSchema, {
        transactionId: new Uint8Array([10, 20])
      })
      const body = toBinary(ActionBeginTransactionResultSchema, bare)

      const transaction = await withActionBody(body).beginTransaction()

      expect(transaction.id).toEqual(new Uint8Array([10, 20]))
    })

    it("terminates on arbitrary bytes and throws only FlightDecodeError", async () => {
      await fc.assert(
        fc.asyncProperty(fc.uint8Array({ maxLength: 64 }), async (bytes) => {
          const outcome = await withActionBody(bytes)
            .beginTransaction()
            .then(
              () => "ok",
              (e: unknown) => e
            )
          return outcome === "ok" || outcome instanceof FlightDecodeError
        }),
        { numRuns: 500 }
      )
    })
  })
})
