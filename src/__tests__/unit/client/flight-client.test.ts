import { create, fromBinary } from "@bufbuild/protobuf"
import { beforeEach, describe, expect, it, vi } from "vitest"

import {
  FlightAuthError,
  FlightCancelledError,
  FlightConnectionError,
  FlightError,
  FlightMessageSizeError,
  FlightPermissionError,
  FlightServerError,
  FlightTimeoutError
} from "../../../client/errors.js"
import type { AuthOptions, Compression } from "../../../client/index.js"
import {
  BasicAuthSchema,
  type FlightData,
  FlightDescriptorSchema
} from "../../../gen/arrow/flight/Flight_pb.js"

// Create mock implementations
const mockGetFlightInfo = vi.fn()
const mockPollFlightInfo = vi.fn()
const mockGetSchema = vi.fn()
const mockListFlights = vi.fn()
const mockListActions = vi.fn()
const mockDoAction = vi.fn()
const mockDoGet = vi.fn()
const mockDoPut = vi.fn()
const mockHandshake = vi.fn()

const mockCreateClient = vi.fn(() => ({
  getFlightInfo: mockGetFlightInfo,
  pollFlightInfo: mockPollFlightInfo,
  getSchema: mockGetSchema,
  listFlights: mockListFlights,
  listActions: mockListActions,
  doAction: mockDoAction,
  doGet: mockDoGet,
  doPut: mockDoPut,
  handshake: mockHandshake
}))

const mockCreateGrpcTransport = vi.fn(() => ({}))

// Mock the ConnectRPC modules to avoid network calls. Everything except
// `createClient` re-exports the real module, so the doubles below can use the
// real ConnectError/Code — a fabricated `code: "UNAUTHENTICATED"` string never
// matches the numeric enum a real rejection carries, which is how the re-auth
// matcher regressed unnoticed.
vi.mock("@connectrpc/connect", async (importOriginal) => {
  const actual = await importOriginal<Record<string, unknown>>()
  return { ...actual, createClient: mockCreateClient }
})

vi.mock("@connectrpc/connect-node", () => ({
  createGrpcTransport: mockCreateGrpcTransport
}))

const mockSessionManagerClose = vi.fn()
const mockSessionManager = vi.fn(function (this: { close: () => void }) {
  this.close = mockSessionManagerClose
})
vi.mock("../../../client/session-manager.js", () => ({
  ClientSessionManager: mockSessionManager
}))

// Import after mocks are set up. Code/ConnectError come from the mocked module
// (which re-exports the real ones); a static import would hoist above the mock
// factories and hit their TDZ.
const { FlightClient } = await import("../../../client/flight-client.js")
const { FlightSqlClient } = await import("../../../client/flight-sql-client.js")
const { Code, ConnectError } = await import("@connectrpc/connect")

// Helper to create async iterables for testing
async function* asyncIterable<T>(items: T[]): AsyncIterable<T> {
  for (const item of items) {
    yield await Promise.resolve(item)
  }
}

beforeEach(() => {
  vi.clearAllMocks()
})

describe("FlightClient", () => {
  describe("a malformed header", () => {
    const url = "https://flight.example.com:8815"

    it.each([
      ["a bearer token", { auth: { type: "bearer", token: "sec_ret\nx" } as const }],
      ["a token no header can hold", { auth: { type: "bearer", token: "sec_ret\u20ac" } as const }],
      [
        "a line break before a non-breaking space",
        { auth: { type: "bearer", token: "sec_ret\n\u00a0" } as const }
      ],
      ["an Authorization header", { headers: { Authorization: "Bearer sec_ret\0x" } }]
    ])("refuses %s before calling the server, without quoting it", async (_, options) => {
      const client = new FlightClient({ url, ...options })
      const error: unknown = await client.getFlightInfo({ type: "path", path: ["a"] }).then(
        () => undefined,
        (reason: unknown) => reason
      )
      expect(error).toBeInstanceOf(FlightError)
      expect(error).toMatchObject({
        message: "Authorization header malformed: copy its value again",
        cause: undefined
      })
      expect(mockGetFlightInfo).not.toHaveBeenCalled()
    })

    it("sends a token that only ends in a line break", async () => {
      mockListActions.mockReturnValue([])
      const client = new FlightClient({ url, auth: { type: "bearer", token: "token\n" } })
      for await (const action of client.listActions()) {
        expect(action).toBeUndefined()
      }
      expect(mockListActions).toHaveBeenCalledTimes(1)
    })
  })

  describe("constructor", () => {
    it("creates client with minimal options", () => {
      const client = new FlightClient({ url: "https://flight.example.com:8815" })

      expect(client).toBeInstanceOf(FlightClient)
      expect(client.url).toBe("https://flight.example.com:8815")
      expect(client.closed).toBe(false)
    })

    it("applies timeoutMs as the deadline on unary calls", async () => {
      mockGetFlightInfo.mockResolvedValue({})
      const client = new FlightClient({
        url: "https://flight.example.com:8815",
        headers: { Authorization: "Bearer token" },
        timeoutMs: 60000
      })

      await client.getFlightInfo({ type: "path", path: ["test"] })

      expect(mockGetFlightInfo).toHaveBeenCalledWith(
        expect.anything(),
        expect.objectContaining({ timeoutMs: 60000 })
      )
    })

    it("builds the session manager with keepalive and window defaults", () => {
      new FlightClient({ url: "http://localhost:8815" })

      expect(mockSessionManager).toHaveBeenCalledWith(
        "http://localhost:8815",
        {
          pingIntervalMs: 30_000,
          pingTimeoutMs: 15_000,
          idleConnectionTimeoutMs: 15 * 60_000
        },
        expect.anything(),
        16 * 1024 * 1024
      )
    })

    it("builds the session manager with configured keepalive options", () => {
      new FlightClient({
        url: "http://localhost:8815",
        pingIntervalMs: 1000,
        pingTimeoutMs: 500,
        idleConnectionTimeoutMs: 2000
      })

      expect(mockSessionManager).toHaveBeenCalledWith(
        "http://localhost:8815",
        {
          pingIntervalMs: 1000,
          pingTimeoutMs: 500,
          idleConnectionTimeoutMs: 2000
        },
        expect.anything(),
        16 * 1024 * 1024
      )
    })
  })

  describe("receive windows", () => {
    it("raises the stream window by default and keeps other session settings", () => {
      new FlightClient({
        url: "http://localhost:8815",
        nodeOptions: { settings: { enablePush: false, initialWindowSize: 1 } }
      })

      expect(mockSessionManager).toHaveBeenCalledWith(
        "http://localhost:8815",
        expect.anything(),
        expect.objectContaining({
          settings: { enablePush: false, initialWindowSize: 16 * 1024 * 1024 }
        }),
        16 * 1024 * 1024
      )
    })

    it("passes configured window sizes to the session manager", () => {
      new FlightClient({
        url: "http://localhost:8815",
        connectionWindowBytes: 1_000_000,
        streamWindowBytes: 200_000
      })

      expect(mockSessionManager).toHaveBeenCalledWith(
        "http://localhost:8815",
        expect.anything(),
        expect.objectContaining({ settings: { initialWindowSize: 200_000 } }),
        1_000_000
      )
    })

    it("hands the session manager to the transport", () => {
      new FlightClient({ url: "http://localhost:8815" })

      expect(mockCreateGrpcTransport).toHaveBeenCalledWith(
        expect.objectContaining({ sessionManager: expect.anything() })
      )
    })

    it.each([
      ["connectionWindowBytes", 65_534],
      ["connectionWindowBytes", 2 ** 31],
      ["streamWindowBytes", 1.5e5 + 0.5],
      ["streamWindowBytes", 0]
    ])("refuses %s of %d", (name, value) => {
      expect(() => new FlightClient({ url: "http://localhost:8815", [name]: value })).toThrow(
        `${name} must be an integer from 65535 to 2147483647`
      )
    })
  })

  describe("call deadlines", () => {
    it("sets no deadline on a unary call when timeoutMs is 0", async () => {
      mockGetSchema.mockResolvedValue({})
      const client = new FlightClient({ url: "http://localhost:8815", timeoutMs: 0 })

      await client.getSchema({ type: "path", path: ["test"] })

      expect(mockGetSchema).toHaveBeenCalledWith(
        expect.anything(),
        expect.objectContaining({ timeoutMs: undefined })
      )
    })

    it("lets a per-call timeoutMs and signal override the client deadline", async () => {
      mockPollFlightInfo.mockResolvedValue({})
      const client = new FlightClient({ url: "http://localhost:8815" })
      const controller = new AbortController()

      await client.pollFlightInfo(
        { type: "path", path: ["test"] },
        { timeoutMs: 5, signal: controller.signal }
      )

      const [, call] = mockPollFlightInfo.mock.calls[0] as [
        unknown,
        { timeoutMs: number; signal: AbortSignal }
      ]
      expect(call.timeoutMs).toBe(5)
      expect(call.signal.aborted).toBe(false)
      controller.abort("stop")
      expect(call.signal.reason).toBe("stop")
    })

    it("sets no default deadline on streaming calls", async () => {
      mockListFlights.mockReturnValue(asyncIterable([]))
      mockListActions.mockReturnValue(asyncIterable([]))
      mockDoAction.mockReturnValue(asyncIterable([]))
      const client = new FlightClient({ url: "http://localhost:8815" })

      for await (const _ of client.listFlights()) {
        // drain
      }
      for await (const _ of client.listActions()) {
        // drain
      }
      for await (const _ of client.doAction({ type: "x" })) {
        // drain
      }

      for (const mock of [mockListFlights, mockListActions, mockDoAction]) {
        expect(mock).toHaveBeenCalledWith(
          expect.anything(),
          expect.objectContaining({ timeoutMs: undefined })
        )
      }
    })

    it("reports the per-call deadline that applied on a stream", async () => {
      mockDoPut.mockImplementation(() => ({
        [Symbol.asyncIterator]: () => ({
          next: async () =>
            Promise.reject(new ConnectError("the operation timed out", Code.DeadlineExceeded))
        })
      }))
      const client = new FlightClient({ url: "http://localhost:8815" })

      const error: unknown = await (async () => {
        for await (const _ of client.doPut(asyncIterable([]), { timeoutMs: 750 })) {
          // drain
        }
      })().catch((e: unknown) => e)

      expect(error).toBeInstanceOf(FlightTimeoutError)
      expect(error).toMatchObject({ timeoutMs: 750 })
    })

    it("reports 0 for a deadline the server enforced on a call with none", async () => {
      mockDoGet.mockImplementation(() => ({
        [Symbol.asyncIterator]: () => ({
          next: async () => Promise.reject(new ConnectError("deadline", Code.DeadlineExceeded))
        })
      }))
      const client = new FlightClient({ url: "http://localhost:8815" })

      const error: unknown = await (async () => {
        for await (const _ of client.doGet({ ticket: new Uint8Array([1]) })) {
          // drain
        }
      })().catch((e: unknown) => e)

      expect(error).toMatchObject({ timeoutMs: 0 })
    })
  })

  describe("url getter", () => {
    it("returns the configured URL", () => {
      const client = new FlightClient({ url: "http://localhost:9999" })

      expect(client.url).toBe("http://localhost:9999")
    })
  })

  describe("closed getter", () => {
    it("returns false initially", () => {
      const client = new FlightClient({ url: "http://localhost:8815" })

      expect(client.closed).toBe(false)
    })

    it("returns true after close", () => {
      const client = new FlightClient({ url: "http://localhost:8815" })

      client.close()

      expect(client.closed).toBe(true)
    })
  })

  describe("close", () => {
    it("marks client as closed", () => {
      const client = new FlightClient({ url: "http://localhost:8815" })

      client.close()

      expect(client.closed).toBe(true)
    })

    it("can be called multiple times", () => {
      const client = new FlightClient({ url: "http://localhost:8815" })

      client.close()
      client.close()

      expect(client.closed).toBe(true)
    })
  })

  describe("getFlightInfo", () => {
    it("throws FlightError when client is closed", async () => {
      const client = new FlightClient({ url: "http://localhost:8815" })
      client.close()

      await expect(client.getFlightInfo({ type: "path", path: ["test"] })).rejects.toThrow(
        FlightError
      )

      await expect(client.getFlightInfo({ type: "path", path: ["test"] })).rejects.toThrow(
        "client is closed"
      )
    })

    it("returns flight info on success with path descriptor", async () => {
      const mockInfo = { flightDescriptor: { path: ["test"] } }
      mockGetFlightInfo.mockResolvedValue(mockInfo)

      const client = new FlightClient({ url: "http://localhost:8815" })
      const result = await client.getFlightInfo({ type: "path", path: ["test"] })

      expect(result).toBe(mockInfo)
      expect(mockGetFlightInfo).toHaveBeenCalledWith(
        create(FlightDescriptorSchema, { type: 1, path: ["test"] }),
        expect.objectContaining({})
      )
    })

    it("returns flight info on success with cmd descriptor", async () => {
      const mockInfo = { flightDescriptor: { cmd: new Uint8Array([1, 2, 3]) } }
      mockGetFlightInfo.mockResolvedValue(mockInfo)

      const client = new FlightClient({ url: "http://localhost:8815" })
      const result = await client.getFlightInfo({ type: "cmd", cmd: new Uint8Array([1, 2, 3]) })

      expect(result).toBe(mockInfo)
      expect(mockGetFlightInfo).toHaveBeenCalledWith(
        create(FlightDescriptorSchema, { type: 2, cmd: new Uint8Array([1, 2, 3]) }),
        expect.objectContaining({})
      )
    })

    it("wraps ConnectRPC errors as FlightServerError with the wire code name", async () => {
      const connectError = new ConnectError("not found", Code.NotFound)
      mockGetFlightInfo.mockRejectedValue(connectError)

      const client = new FlightClient({ url: "http://localhost:8815" })

      const rejection = client.getFlightInfo({ type: "path", path: ["test"] })
      await expect(rejection).rejects.toThrow(FlightServerError)
      await expect(rejection).rejects.toMatchObject({ code: "not_found" })
    })

    describe("transport failures", () => {
      // Shaped like connect-node's connectErrorFromNodeReason output: the code
      // it picks, with the node error kept as cause
      function nodeError(code: string, message: string): Error {
        return Object.assign(new Error(message), { code })
      }
      function transportError(code: number, cause: Error): InstanceType<typeof ConnectError> {
        const error = new ConnectError(cause.message, code)
        error.cause = cause
        return error
      }

      it("maps a refused connection to FlightConnectionError with the url", async () => {
        const connectError = transportError(
          Code.Unavailable,
          nodeError("ECONNREFUSED", "connect ECONNREFUSED 127.0.0.1:8815")
        )
        mockGetFlightInfo.mockRejectedValue(connectError)

        const client = new FlightClient({ url: "http://localhost:8815" })
        const error: unknown = await client
          .getFlightInfo({ type: "path", path: ["test"] })
          .catch((e: unknown) => e)

        expect(FlightConnectionError.isError(error)).toBe(true)
        expect(error).toMatchObject({ url: "http://localhost:8815", cause: connectError })
      })

      it("maps a reset connection to FlightConnectionError", async () => {
        const connectError = transportError(
          Code.Aborted,
          nodeError("ECONNRESET", "read ECONNRESET")
        )
        mockGetFlightInfo.mockRejectedValue(connectError)

        const client = new FlightClient({ url: "http://localhost:8815" })
        const error: unknown = await client
          .getFlightInfo({ type: "path", path: ["test"] })
          .catch((e: unknown) => e)

        expect(FlightConnectionError.isError(error)).toBe(true)
        expect(error).toMatchObject({ cause: connectError })
      })

      it("maps a call Bun 1.3 ends with its connection to FlightConnectionError", async () => {
        const connectError = transportError(
          Code.Internal,
          new Error("Stream closed with error code NGHTTP2_CANCEL")
        )
        mockGetFlightInfo.mockRejectedValue(connectError)

        const client = new FlightClient({ url: "http://localhost:8815" })
        const error: unknown = await client
          .getFlightInfo({ type: "path", path: ["test"] })
          .catch((e: unknown) => e)

        expect(FlightConnectionError.isError(error)).toBe(true)
        expect(error).toMatchObject({ cause: connectError })
      })

      it("maps an aborted call with a refused stream to FlightConnectionError", async () => {
        const connectError = transportError(
          Code.Aborted,
          new Error("http/2 stream closed with error code REFUSED_STREAM (0x7)")
        )
        mockGetFlightInfo.mockRejectedValue(connectError)

        const client = new FlightClient({ url: "http://localhost:8815" })

        await expect(client.getFlightInfo({ type: "path", path: ["test"] })).rejects.toThrow(
          FlightConnectionError
        )
      })

      it("keeps a server-chosen abort as FlightServerError", async () => {
        mockGetFlightInfo.mockRejectedValue(new ConnectError("transaction conflict", Code.Aborted))

        const client = new FlightClient({ url: "http://localhost:8815" })
        const rejection = client.getFlightInfo({ type: "path", path: ["test"] })

        await expect(rejection).rejects.toThrow(FlightServerError)
        await expect(rejection).rejects.toMatchObject({ code: "aborted" })
      })

      it("maps a deadline to FlightTimeoutError with the configured timeout", async () => {
        const connectError = new ConnectError("the operation timed out", Code.DeadlineExceeded)
        mockGetFlightInfo.mockRejectedValue(connectError)

        const client = new FlightClient({ url: "http://localhost:8815", timeoutMs: 1234 })
        const error: unknown = await client
          .getFlightInfo({ type: "path", path: ["test"] })
          .catch((e: unknown) => e)

        expect(FlightTimeoutError.isError(error)).toBe(true)
        expect(error).toMatchObject({ timeoutMs: 1234, cause: connectError })
      })

      it("maps a cancelled call to FlightCancelledError", async () => {
        const connectError = new ConnectError("operation was aborted", Code.Canceled)
        mockGetFlightInfo.mockRejectedValue(connectError)

        const client = new FlightClient({ url: "http://localhost:8815" })
        const error: unknown = await client
          .getFlightInfo({ type: "path", path: ["test"] })
          .catch((e: unknown) => e)

        expect(FlightCancelledError.isError(error)).toBe(true)
        expect(error).toMatchObject({ cause: connectError })
      })

      it("maps a refused connection on a stream to FlightConnectionError", async () => {
        const connectError = transportError(
          Code.Unavailable,
          nodeError("ECONNREFUSED", "connect ECONNREFUSED 127.0.0.1:8815")
        )
        mockDoGet.mockImplementation(() => ({
          [Symbol.asyncIterator]: () => ({
            next: async () => Promise.reject(connectError)
          })
        }))

        const client = new FlightClient({ url: "http://localhost:8815" })
        const stream = client.doGet({ ticket: new Uint8Array([1]) })

        await expect(
          (async () => {
            for await (const _ of stream) {
              // drain
            }
          })()
        ).rejects.toThrow(FlightConnectionError)
      })
    })

    it("wraps unknown errors as FlightError", async () => {
      mockGetFlightInfo.mockRejectedValue("unknown error")

      const client = new FlightClient({ url: "http://localhost:8815" })

      await expect(client.getFlightInfo({ type: "path", path: ["test"] })).rejects.toThrow(
        FlightError
      )
    })

    it("returns FlightError unchanged", async () => {
      const flightError = new FlightError("already wrapped")
      mockGetFlightInfo.mockRejectedValue(flightError)

      const client = new FlightClient({ url: "http://localhost:8815" })

      await expect(client.getFlightInfo({ type: "path", path: ["test"] })).rejects.toBe(flightError)
    })
  })

  describe("pollFlightInfo", () => {
    it("throws FlightError when client is closed", async () => {
      const client = new FlightClient({ url: "http://localhost:8815" })
      client.close()

      await expect(
        client.pollFlightInfo({ type: "cmd", cmd: new Uint8Array([1, 2, 3]) })
      ).rejects.toThrow("client is closed")
    })

    it("returns poll info on success", async () => {
      const mockPollInfo = { info: { flightDescriptor: {} } }
      mockPollFlightInfo.mockResolvedValue(mockPollInfo)

      const client = new FlightClient({ url: "http://localhost:8815" })
      const result = await client.pollFlightInfo({ type: "path", path: ["test"] })

      expect(result).toBe(mockPollInfo)
    })

    it("wraps errors as FlightError", async () => {
      mockPollFlightInfo.mockRejectedValue(new Error("network error"))

      const client = new FlightClient({ url: "http://localhost:8815" })

      await expect(client.pollFlightInfo({ type: "path", path: ["test"] })).rejects.toThrow(
        FlightError
      )
    })
  })

  describe("getSchema", () => {
    it("throws FlightError when client is closed", async () => {
      const client = new FlightClient({ url: "http://localhost:8815" })
      client.close()

      await expect(client.getSchema({ type: "path", path: ["dataset"] })).rejects.toThrow(
        "client is closed"
      )
    })

    it("returns schema on success", async () => {
      const mockSchema = { schema: new Uint8Array([1, 2, 3]) }
      mockGetSchema.mockResolvedValue(mockSchema)

      const client = new FlightClient({ url: "http://localhost:8815" })
      const result = await client.getSchema({ type: "path", path: ["dataset"] })

      expect(result).toBe(mockSchema)
    })

    it("wraps errors as FlightError", async () => {
      mockGetSchema.mockRejectedValue(new Error("network error"))

      const client = new FlightClient({ url: "http://localhost:8815" })

      await expect(client.getSchema({ type: "path", path: ["dataset"] })).rejects.toThrow(
        FlightError
      )
    })
  })

  describe("listFlights", () => {
    it("throws FlightError when client is closed", async () => {
      const client = new FlightClient({ url: "http://localhost:8815" })
      client.close()

      const iterable = client.listFlights()

      await expect(iterable[Symbol.asyncIterator]().next()).rejects.toThrow("client is closed")
    })

    it("yields flights on success", async () => {
      const flights = [{ flightDescriptor: { path: ["a"] } }, { flightDescriptor: { path: ["b"] } }]
      mockListFlights.mockReturnValue(asyncIterable(flights))

      const client = new FlightClient({ url: "http://localhost:8815" })
      const results: unknown[] = []

      for await (const flight of client.listFlights()) {
        results.push(flight)
      }

      expect(results).toEqual(flights)
    })

    it("passes criteria expression", async () => {
      mockListFlights.mockReturnValue(asyncIterable([]))

      const client = new FlightClient({ url: "http://localhost:8815" })
      const expression = new Uint8Array([1, 2, 3])

      for await (const _ of client.listFlights({ expression })) {
        // consume iterator
      }

      expect(mockListFlights).toHaveBeenCalledWith({ expression }, expect.objectContaining({}))
    })

    it("uses empty expression when no criteria provided", async () => {
      mockListFlights.mockReturnValue(asyncIterable([]))

      const client = new FlightClient({ url: "http://localhost:8815" })

      for await (const _ of client.listFlights()) {
        // consume iterator
      }

      expect(mockListFlights).toHaveBeenCalledWith(
        { expression: new Uint8Array() },
        expect.objectContaining({})
      )
    })

    it("wraps errors as FlightError", async () => {
      mockListFlights.mockImplementation(() => {
        throw new Error("network error")
      })

      const client = new FlightClient({ url: "http://localhost:8815" })

      await expect(client.listFlights()[Symbol.asyncIterator]().next()).rejects.toThrow(FlightError)
    })
  })

  describe("listActions", () => {
    it("throws FlightError when client is closed", async () => {
      const client = new FlightClient({ url: "http://localhost:8815" })
      client.close()

      const iterable = client.listActions()

      await expect(iterable[Symbol.asyncIterator]().next()).rejects.toThrow("client is closed")
    })

    it("yields actions on success", async () => {
      const actions = [{ type: "action1" }, { type: "action2" }]
      mockListActions.mockReturnValue(asyncIterable(actions))

      const client = new FlightClient({ url: "http://localhost:8815" })
      const results: unknown[] = []

      for await (const action of client.listActions()) {
        results.push(action)
      }

      expect(results).toEqual(actions)
    })

    it("wraps errors as FlightError", async () => {
      mockListActions.mockImplementation(() => {
        throw new Error("network error")
      })

      const client = new FlightClient({ url: "http://localhost:8815" })

      await expect(client.listActions()[Symbol.asyncIterator]().next()).rejects.toThrow(FlightError)
    })
  })

  describe("doAction", () => {
    it("throws FlightError when client is closed", async () => {
      const client = new FlightClient({ url: "http://localhost:8815" })
      client.close()

      const iterable = client.doAction({ type: "test-action" })

      await expect(iterable[Symbol.asyncIterator]().next()).rejects.toThrow("client is closed")
    })

    it("yields results on success", async () => {
      const results = [{ body: new Uint8Array([1]) }, { body: new Uint8Array([2]) }]
      mockDoAction.mockReturnValue(asyncIterable(results))

      const client = new FlightClient({ url: "http://localhost:8815" })
      const collected: unknown[] = []

      for await (const result of client.doAction({ type: "test-action" })) {
        collected.push(result)
      }

      expect(collected).toEqual(results)
    })

    it("passes action type and body", async () => {
      mockDoAction.mockReturnValue(asyncIterable([]))

      const client = new FlightClient({ url: "http://localhost:8815" })
      const body = new Uint8Array([1, 2, 3])

      for await (const _ of client.doAction({ type: "my-action", body })) {
        // consume iterator
      }

      expect(mockDoAction).toHaveBeenCalledWith(
        { type: "my-action", body },
        expect.objectContaining({})
      )
    })

    it("uses empty body when not provided", async () => {
      mockDoAction.mockReturnValue(asyncIterable([]))

      const client = new FlightClient({ url: "http://localhost:8815" })

      for await (const _ of client.doAction({ type: "no-body-action" })) {
        // consume iterator
      }

      expect(mockDoAction).toHaveBeenCalledWith(
        { type: "no-body-action", body: new Uint8Array() },
        expect.objectContaining({})
      )
    })

    it("wraps errors as FlightError", async () => {
      mockDoAction.mockImplementation(() => {
        throw new Error("network error")
      })

      const client = new FlightClient({ url: "http://localhost:8815" })

      await expect(
        client.doAction({ type: "test" })[Symbol.asyncIterator]().next()
      ).rejects.toThrow(FlightError)
    })
  })

  describe("doGet", () => {
    it("throws FlightError when client is closed", async () => {
      const client = new FlightClient({ url: "http://localhost:8815" })
      client.close()

      const iterable = client.doGet({ ticket: new Uint8Array([1, 2, 3]) })

      await expect(iterable[Symbol.asyncIterator]().next()).rejects.toThrow("client is closed")
    })

    it("yields FlightData messages on success", async () => {
      const dataMessages = [
        {
          $typeName: "arrow.flight.protocol.FlightData",
          dataHeader: new Uint8Array([0]),
          dataBody: new Uint8Array([1, 2]),
          appMetadata: new Uint8Array()
        },
        {
          $typeName: "arrow.flight.protocol.FlightData",
          dataHeader: new Uint8Array([0]),
          dataBody: new Uint8Array([3, 4]),
          appMetadata: new Uint8Array()
        }
      ]
      mockDoGet.mockReturnValue(asyncIterable(dataMessages))

      const client = new FlightClient({ url: "http://localhost:8815" })
      const collected: unknown[] = []

      for await (const data of client.doGet({ ticket: new Uint8Array([5]) })) {
        collected.push(data)
      }

      expect(collected).toHaveLength(2)
      expect(collected[0]).toMatchObject({ dataBody: new Uint8Array([1, 2]) })
      expect(collected[1]).toMatchObject({ dataBody: new Uint8Array([3, 4]) })
    })

    it("wraps errors as FlightError", async () => {
      mockDoGet.mockImplementation(() => {
        throw new Error("network error")
      })

      const client = new FlightClient({ url: "http://localhost:8815" })
      const iterable = client.doGet({ ticket: new Uint8Array([1]) })

      await expect(iterable[Symbol.asyncIterator]().next()).rejects.toThrow(FlightError)
    })
  })

  describe("doPut", () => {
    it("throws FlightError when client is closed", async () => {
      const client = new FlightClient({ url: "http://localhost:8815" })
      client.close()

      const data = asyncIterable([
        {
          $typeName: "arrow.flight.protocol.FlightData" as const,
          dataHeader: new Uint8Array(),
          dataBody: new Uint8Array([1, 2, 3]),
          appMetadata: new Uint8Array(),
          flightDescriptor: undefined
        }
      ])

      const iterable = client.doPut(data)

      await expect(iterable[Symbol.asyncIterator]().next()).rejects.toThrow("client is closed")
    })

    it("yields PutResult messages on success", async () => {
      const putResults = [
        { appMetadata: new Uint8Array([1]) },
        { appMetadata: new Uint8Array([2]) }
      ]
      mockDoPut.mockReturnValue(asyncIterable(putResults))

      const client = new FlightClient({ url: "http://localhost:8815" })

      const data = asyncIterable([
        {
          $typeName: "arrow.flight.protocol.FlightData" as const,
          dataHeader: new Uint8Array(),
          dataBody: new Uint8Array([1, 2, 3]),
          appMetadata: new Uint8Array(),
          flightDescriptor: undefined
        }
      ])

      const collected: unknown[] = []
      for await (const result of client.doPut(data)) {
        collected.push(result)
      }

      expect(collected).toHaveLength(2)
      expect(collected[0]).toMatchObject({ appMetadata: new Uint8Array([1]) })
      expect(collected[1]).toMatchObject({ appMetadata: new Uint8Array([2]) })
    })

    it("rejects with the input's own error class when its input throws", async () => {
      class SourceExhaustedError extends Error {}
      // eslint-disable-next-line require-yield -- acknowledges nothing
      mockDoPut.mockImplementation(async function* (data: AsyncIterable<unknown>) {
        for await (const _ of data) {
          // drain
        }
      })
      // eslint-disable-next-line require-yield -- fails before its first message
      async function* input(): AsyncGenerator<FlightData> {
        await Promise.resolve()
        throw new SourceExhaustedError("source exhausted")
      }

      const client = new FlightClient({ url: "http://localhost:8815" })
      const iterable = client.doPut(input())
      const error: unknown = await iterable[Symbol.asyncIterator]()
        .next()
        .then(
          () => undefined,
          (reason: unknown) => reason
        )

      expect(error).toBeInstanceOf(SourceExhaustedError)
      expect(error).not.toBeInstanceOf(FlightError)
    })

    it("keeps a server refusal mid-upload as FlightServerError", async () => {
      // eslint-disable-next-line require-yield -- refuses before acknowledging
      mockDoPut.mockImplementation(async function* () {
        await Promise.resolve()
        throw new ConnectError("table is read only", Code.FailedPrecondition)
      })

      const client = new FlightClient({ url: "http://localhost:8815" })
      const iterable = client.doPut(asyncIterable([]))

      await expect(iterable[Symbol.asyncIterator]().next()).rejects.toBeInstanceOf(
        FlightServerError
      )
    })

    it("wraps errors as FlightError", async () => {
      mockDoPut.mockImplementation(() => {
        throw new Error("upload failed")
      })

      const client = new FlightClient({ url: "http://localhost:8815" })

      const data = asyncIterable([
        {
          $typeName: "arrow.flight.protocol.FlightData" as const,
          dataHeader: new Uint8Array(),
          dataBody: new Uint8Array([1, 2, 3]),
          appMetadata: new Uint8Array(),
          flightDescriptor: undefined
        }
      ])

      const iterable = client.doPut(data)

      await expect(iterable[Symbol.asyncIterator]().next()).rejects.toThrow(FlightError)
    })
  })

  describe("authenticated getter", () => {
    it("returns false initially", () => {
      const client = new FlightClient({ url: "http://localhost:8815" })

      expect(client.authenticated).toBe(false)
    })
  })

  describe("handshake", () => {
    it("throws FlightError when client is closed", async () => {
      const client = new FlightClient({
        url: "http://localhost:8815",
        auth: { type: "basic", credentials: { username: "user", password: "pass" } }
      })
      client.close()

      await expect(client.handshake()).rejects.toThrow("client is closed")
    })

    it("throws FlightError when no payload and no basic auth configured", async () => {
      const client = new FlightClient({ url: "http://localhost:8815" })

      await expect(client.handshake()).rejects.toThrow(
        "no handshake payload provided and no basic auth credentials configured"
      )
    })

    it("performs handshake with basic auth credentials", async () => {
      const tokenBytes = new TextEncoder().encode("test-token")
      mockHandshake.mockReturnValue(asyncIterable([{ protocolVersion: 0n, payload: tokenBytes }]))

      const client = new FlightClient({
        url: "http://localhost:8815",
        auth: { type: "basic", credentials: { username: "user", password: "pass" } }
      })

      const token = await client.handshake()

      expect(token).toBe("test-token")
      expect(client.authenticated).toBe(true)
      expect(mockHandshake).toHaveBeenCalled()
    })

    describe("with basic credentials", () => {
      type Call = { headers: Record<string, string>; onHeader: (headers: Headers) => void }
      const auth = {
        type: "basic" as const,
        credentials: { username: "user", password: "pässword" }
      }
      const path = { type: "path" as const, path: ["test"] }

      /** A server that answers a handshake with a header token, a payload token, or both. */
      function answer({ header, payload }: { header?: string; payload?: string }): void {
        mockHandshake.mockImplementation(async function* (_requests: unknown, call: Call) {
          call.onHeader(new Headers(header === undefined ? {} : { authorization: header }))
          await Promise.resolve()
          if (payload !== undefined) {
            yield { protocolVersion: 0n, payload: new TextEncoder().encode(payload) }
          }
        })
      }

      const tokenSent = (call: number): string | undefined =>
        (mockGetFlightInfo.mock.calls[call][1] as Call).headers.Authorization

      it("sends them in a Basic header and in the payload", async () => {
        answer({ payload: "t" })
        await new FlightClient({ url: "http://localhost:8815", auth }).handshake()

        const [requests, call] = mockHandshake.mock.calls[0] as [
          AsyncIterable<{ payload: Uint8Array }>,
          Call
        ]
        expect(call.headers.Authorization).toBe(
          `Basic ${Buffer.from("user:pässword", "utf8").toString("base64")}`
        )
        for await (const { payload } of requests) {
          expect(fromBinary(BasicAuthSchema, payload)).toMatchObject(auth.credentials)
        }
      })

      it.each([
        ["only in the header", { header: "Bearer from-header" }, "from-header"],
        [
          "in both, the header winning",
          { header: "bearer from-header", payload: "placeholder" },
          "from-header"
        ],
        ["only in the payload", { payload: "from-payload" }, "from-payload"],
        [
          "in the payload beside a header of another scheme",
          { header: "Negotiate x", payload: "from-payload" },
          "from-payload"
        ]
      ])("uses a token that comes %s", async (_where, response, expected) => {
        answer(response)
        mockGetFlightInfo.mockResolvedValue({})
        const client = new FlightClient({ url: "http://localhost:8815", auth })
        await client.getFlightInfo(path)
        expect(tokenSent(0)).toBe(`Bearer ${expected}`)
      })

      it("adopts a token rotated in a later response's header", async () => {
        answer({ payload: "first" })
        mockGetFlightInfo.mockImplementation(async (_descriptor: unknown, call: Call) => {
          call.onHeader(new Headers({ authorization: "Bearer second" }))
          return Promise.resolve({})
        })
        const client = new FlightClient({ url: "http://localhost:8815", auth })
        await client.getFlightInfo(path)
        await client.getFlightInfo(path)
        expect([tokenSent(0), tokenSent(1)]).toEqual(["Bearer first", "Bearer second"])
      })

      it("ignores a rotated token on a response older than a refresh", async () => {
        answer({ payload: "first" })
        mockGetFlightInfo.mockResolvedValue({})
        const client = new FlightClient({ url: "http://localhost:8815", auth })
        await client.getFlightInfo(path)
        const { onHeader } = mockGetFlightInfo.mock.calls[0][1] as Call

        answer({ payload: "refreshed" })
        await client.authenticate()
        onHeader(new Headers({ authorization: "Bearer late" }))

        await client.getFlightInfo(path)
        expect(tokenSent(1)).toBe("Bearer refreshed")
      })
    })

    it("keeps the caller's own header when a server volunteers a token", async () => {
      mockGetFlightInfo.mockImplementation(
        async (_descriptor: unknown, call: { onHeader: (headers: Headers) => void }) => {
          call.onHeader(new Headers({ authorization: "Bearer unasked" }))
          return Promise.resolve({})
        }
      )
      const client = new FlightClient({
        url: "http://localhost:8815",
        headers: { authorization: "Custom scheme" }
      })
      await client.getFlightInfo({ type: "path", path: ["a"] })
      await client.getFlightInfo({ type: "path", path: ["b"] })
      expect(mockGetFlightInfo.mock.calls[1][1]).toMatchObject({
        headers: { authorization: "Custom scheme" }
      })
    })

    it("performs handshake with custom payload", async () => {
      const tokenBytes = new TextEncoder().encode("custom-token")
      mockHandshake.mockReturnValue(asyncIterable([{ protocolVersion: 0n, payload: tokenBytes }]))

      const client = new FlightClient({ url: "http://localhost:8815" })
      const customPayload = new Uint8Array([1, 2, 3, 4])

      const token = await client.handshake(customPayload)

      expect(token).toBe("custom-token")
      expect(client.authenticated).toBe(true)
    })

    it("throws FlightAuthError when no response from server", async () => {
      mockHandshake.mockReturnValue(asyncIterable([]))

      const client = new FlightClient({
        url: "http://localhost:8815",
        auth: { type: "basic", credentials: { username: "user", password: "pass" } }
      })

      await expect(client.handshake()).rejects.toThrow(FlightAuthError)
      await expect(client.handshake()).rejects.toThrow("handshake failed: no response from server")
    })

    it("wraps errors as FlightError", async () => {
      mockHandshake.mockImplementation(() => {
        throw new Error("network error")
      })

      const client = new FlightClient({
        url: "http://localhost:8815",
        auth: { type: "basic", credentials: { username: "user", password: "pass" } }
      })

      await expect(client.handshake()).rejects.toThrow(FlightError)
    })
  })

  describe("authenticate", () => {
    it("throws FlightError when client is closed", async () => {
      const client = new FlightClient({ url: "http://localhost:8815" })
      client.close()

      await expect(client.authenticate()).rejects.toThrow("client is closed")
    })

    it("calls handshake for basic auth", async () => {
      const tokenBytes = new TextEncoder().encode("auth-token")
      mockHandshake.mockReturnValue(asyncIterable([{ protocolVersion: 0n, payload: tokenBytes }]))

      const client = new FlightClient({
        url: "http://localhost:8815",
        auth: { type: "basic", credentials: { username: "user", password: "pass" } }
      })

      const token = await client.authenticate()

      expect(token).toBe("auth-token")
      expect(client.authenticated).toBe(true)
    })

    it("returns token and sets authenticated for bearer auth", async () => {
      const client = new FlightClient({
        url: "http://localhost:8815",
        auth: { type: "bearer", token: "my-bearer-token" }
      })

      const token = await client.authenticate()

      expect(token).toBe("my-bearer-token")
      expect(client.authenticated).toBe(true)
    })

    it("returns undefined when no auth configured", async () => {
      const client = new FlightClient({ url: "http://localhost:8815" })

      const token = await client.authenticate()

      expect(token).toBeUndefined()
    })
  })

  describe("authentication headers", () => {
    it("includes auth token in requests after handshake", async () => {
      const tokenBytes = new TextEncoder().encode("session-token")
      mockHandshake.mockReturnValue(asyncIterable([{ protocolVersion: 0n, payload: tokenBytes }]))
      mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({
        url: "http://localhost:8815",
        auth: { type: "basic", credentials: { username: "user", password: "pass" } }
      })

      await client.handshake()
      await client.getFlightInfo({ type: "path", path: ["test"] })

      expect(mockGetFlightInfo).toHaveBeenCalledWith(
        expect.anything(),
        expect.objectContaining({
          headers: expect.objectContaining({
            Authorization: "Bearer session-token"
          })
        })
      )
    })

    it("includes bearer token in requests without handshake", async () => {
      mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({
        url: "http://localhost:8815",
        auth: { type: "bearer", token: "my-token" }
      })

      await client.getFlightInfo({ type: "path", path: ["test"] })

      expect(mockGetFlightInfo).toHaveBeenCalledWith(
        expect.anything(),
        expect.objectContaining({
          headers: expect.objectContaining({
            Authorization: "Bearer my-token"
          })
        })
      )
    })

    it("sends a single authorization value over a lowercase caller header", async () => {
      const tokenBytes = new TextEncoder().encode("session-token")
      mockHandshake.mockReturnValue(asyncIterable([{ protocolVersion: 0n, payload: tokenBytes }]))
      mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({
        url: "http://localhost:8815",
        headers: { authorization: "Bearer static", "X-Custom": "value" },
        auth: { type: "basic", credentials: { username: "user", password: "pass" } }
      })

      await client.handshake()
      await client.getFlightInfo({ type: "path", path: ["test"] })

      const { headers } = mockGetFlightInfo.mock.calls[0]?.[1] as {
        headers: Record<string, string>
      }
      const authValues = Object.entries(headers)
        .filter(([name]) => name.toLowerCase() === "authorization")
        .map(([, value]) => value)
      expect(authValues).toEqual(["Bearer session-token"])
      expect(headers["X-Custom"]).toBe("value")
    })

    it("keeps a caller authorization header when no credential applies", async () => {
      mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({
        url: "http://localhost:8815",
        headers: { authorization: "Custom scheme" }
      })

      await client.getFlightInfo({ type: "path", path: ["test"] })

      expect(mockGetFlightInfo).toHaveBeenCalledWith(
        expect.anything(),
        expect.objectContaining({ headers: { authorization: "Custom scheme" } })
      )
    })

    it("reads callHeaders for each call, over the headers of the same name", async () => {
      let traceparent = "00-one"
      const client = new FlightClient({
        url: "https://flight.example.com:8815",
        headers: { Traceparent: "00-fixed", "X-Custom": "value" },
        callHeaders: () => ({ traceparent })
      })
      mockGetFlightInfo.mockResolvedValue({ endpoint: [] })
      mockDoGet.mockImplementation(() => asyncIterable([]))

      await client.getFlightInfo({ type: "path", path: ["a"] })
      traceparent = "00-two"
      for await (const _ of client.doGet({ ticket: new Uint8Array() })) {
        // No messages
      }

      const sent = [mockGetFlightInfo, mockDoGet].map(
        (mock) => (mock.mock.calls[0]?.[1] as { headers: Record<string, string> }).headers
      )
      expect(sent).toEqual([
        { "X-Custom": "value", traceparent: "00-one" },
        { "X-Custom": "value", traceparent: "00-two" }
      ])
    })

    it("sends its own token over an authorization header from callHeaders", async () => {
      const client = new FlightClient({
        url: "https://flight.example.com:8815",
        auth: { type: "bearer", token: "real" },
        callHeaders: () => ({ authorization: "Bearer other" })
      })
      mockGetFlightInfo.mockResolvedValue({ endpoint: [] })

      await client.getFlightInfo({ type: "path", path: ["a"] })

      expect(
        (mockGetFlightInfo.mock.calls[0]?.[1] as { headers: Record<string, string> }).headers
      ).toEqual({ Authorization: "Bearer real" })
    })

    it("refuses a malformed header from callHeaders without quoting it", async () => {
      const client = new FlightClient({
        url: "https://flight.example.com:8815",
        callHeaders: () => ({ "X-Token": "sec_ret\nx" })
      })
      await expect(client.getFlightInfo({ type: "path", path: ["a"] })).rejects.toThrow(
        "X-Token header malformed: copy its value again"
      )
      expect(mockGetFlightInfo).not.toHaveBeenCalled()
    })

    it("preserves custom headers alongside auth", async () => {
      mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({
        url: "http://localhost:8815",
        headers: { "X-Custom": "value" },
        auth: { type: "bearer", token: "my-token" }
      })

      await client.getFlightInfo({ type: "path", path: ["test"] })

      expect(mockGetFlightInfo).toHaveBeenCalledWith(
        expect.anything(),
        expect.objectContaining({
          headers: expect.objectContaining({
            "X-Custom": "value",
            Authorization: "Bearer my-token"
          })
        })
      )
    })
  })

  describe("error handling for auth errors", () => {
    it("wraps UNAUTHENTICATED errors as FlightAuthError", async () => {
      const authError = new ConnectError("invalid or expired token", Code.Unauthenticated)
      mockGetFlightInfo.mockRejectedValue(authError)

      const client = new FlightClient({ url: "http://localhost:8815" })

      await expect(client.getFlightInfo({ type: "path", path: ["test"] })).rejects.toThrow(
        FlightAuthError
      )
    })

    it("wraps PERMISSION_DENIED errors as FlightPermissionError, not FlightAuthError", async () => {
      const denied = new ConnectError("permission denied", Code.PermissionDenied)
      mockGetFlightInfo.mockRejectedValue(denied)

      const client = new FlightClient({ url: "http://localhost:8815" })
      const error: unknown = await client
        .getFlightInfo({ type: "path", path: ["test"] })
        .catch((caught: unknown) => caught)

      expect(error).toBeInstanceOf(FlightPermissionError)
      expect(error).not.toBeInstanceOf(FlightAuthError)
      expect(error).toMatchObject({
        message: "getFlightInfo failed: [permission_denied] permission denied",
        cause: denied
      })
    })
  })

  describe("TLS configuration", () => {
    it("passes TLS cert and key to transport", () => {
      new FlightClient({
        url: "https://flight.example.com",
        tls: {
          cert: "cert-data",
          key: "key-data"
        }
      })

      expect(mockSessionManager).toHaveBeenCalledWith(
        expect.anything(),
        expect.anything(),
        expect.objectContaining({
          cert: "cert-data",
          key: "key-data"
        }),
        expect.anything()
      )
    })

    it("passes TLS ca to transport", () => {
      new FlightClient({
        url: "https://flight.example.com",
        tls: {
          ca: "ca-data"
        }
      })

      expect(mockSessionManager).toHaveBeenCalledWith(
        expect.anything(),
        expect.anything(),
        expect.objectContaining({
          ca: "ca-data"
        }),
        expect.anything()
      )
    })

    it("passes TLS passphrase to transport", () => {
      new FlightClient({
        url: "https://flight.example.com",
        tls: {
          passphrase: "secret"
        }
      })

      expect(mockSessionManager).toHaveBeenCalledWith(
        expect.anything(),
        expect.anything(),
        expect.objectContaining({
          passphrase: "secret"
        }),
        expect.anything()
      )
    })

    it("passes TLS rejectUnauthorized to transport", () => {
      new FlightClient({
        url: "https://flight.example.com",
        tls: {
          rejectUnauthorized: false
        }
      })

      expect(mockSessionManager).toHaveBeenCalledWith(
        expect.anything(),
        expect.anything(),
        expect.objectContaining({
          rejectUnauthorized: false
        }),
        expect.anything()
      )
    })

    it("ignores empty passphrase", () => {
      new FlightClient({
        url: "https://flight.example.com",
        tls: {
          passphrase: ""
        }
      })

      expect(mockSessionManager).toHaveBeenCalledWith(
        expect.anything(),
        expect.anything(),
        expect.not.objectContaining({
          passphrase: ""
        }),
        expect.anything()
      )
    })

    it("merges nodeOptions with TLS options", () => {
      new FlightClient({
        url: "https://flight.example.com",
        nodeOptions: { timeout: 5000 },
        tls: {
          cert: "cert-data"
        }
      })

      expect(mockSessionManager).toHaveBeenCalledWith(
        expect.anything(),
        expect.anything(),
        expect.objectContaining({
          timeout: 5000,
          cert: "cert-data"
        }),
        expect.anything()
      )
    })

    it("refuses tls options on an http url", () => {
      expect(
        () => new FlightClient({ url: "http://flight.example.com", tls: { ca: "ca-data" } })
      ).toThrow(FlightError)
      expect(mockCreateGrpcTransport).not.toHaveBeenCalled()
    })

    it("refuses tls options on a url with no scheme", () => {
      expect(() => new FlightClient({ url: "flight.example.com:8815", tls: {} })).toThrow(
        "tls options require an https:// url"
      )
    })

    it("accepts an https url in any case", () => {
      expect(
        () => new FlightClient({ url: "HTTPS://flight.example.com", tls: { ca: "ca-data" } })
      ).not.toThrow()
    })

    it("accepts an http url without tls options", () => {
      expect(() => new FlightClient({ url: "http://flight.example.com" })).not.toThrow()
    })
  })

  describe("message size and compression", () => {
    const gzip: Compression = {
      name: "gzip",
      compress: async () => Promise.resolve(new Uint8Array()),
      decompress: async () => Promise.resolve(new Uint8Array())
    }

    it("passes readMaxBytes, writeMaxBytes and the compression options to the transport", () => {
      new FlightClient({
        url: "https://flight.example.com",
        readMaxBytes: 1024,
        writeMaxBytes: 2048,
        sendCompression: gzip,
        acceptCompression: [gzip]
      })

      expect(mockCreateGrpcTransport).toHaveBeenCalledWith(
        expect.objectContaining({
          readMaxBytes: 1024,
          writeMaxBytes: 2048,
          sendCompression: gzip,
          acceptCompression: [gzip]
        })
      )
    })

    it("caps reads at 64 MiB by default rather than the transport's 4 GiB", () => {
      new FlightClient({ url: "https://flight.example.com" })

      expect(mockCreateGrpcTransport).toHaveBeenCalledWith(
        expect.objectContaining({ readMaxBytes: 64 * 1024 * 1024 })
      )
    })

    it.each([
      ["readMaxBytes", 0],
      ["readMaxBytes", 1.5],
      ["readMaxBytes", 0x1_0000_0000],
      ["writeMaxBytes", -1],
      ["writeMaxBytes", Number.NaN]
    ])("refuses %s of %d", (name, value) => {
      expect(() => new FlightClient({ url: "https://flight.example.com", [name]: value })).toThrow(
        `${name} must be an integer from 1 to 4294967295`
      )
    })

    it("maps the read limit error to FlightMessageSizeError naming the limit", async () => {
      mockDoGet.mockImplementation(() => {
        throw new ConnectError(
          "message size 2097157 is larger than configured readMaxBytes 1048576",
          Code.ResourceExhausted
        )
      })

      const client = new FlightClient({ url: "http://localhost:8815", readMaxBytes: 1_048_576 })
      const stream = client.doGet({ ticket: new Uint8Array([1]) })
      const next = stream[Symbol.asyncIterator]().next()

      await expect(next).rejects.toThrow(FlightMessageSizeError)
      await expect(next).rejects.toMatchObject({
        message:
          "doGet failed: message size 2097157 is larger than configured readMaxBytes 1048576",
        limit: "readMaxBytes",
        limitBytes: 1_048_576
      })
    })

    it("maps the write limit error to FlightMessageSizeError with the default limit", async () => {
      mockDoPut.mockImplementation(() => {
        throw new ConnectError(
          "message size 5000000000 is larger than configured writeMaxBytes 4294967295",
          Code.ResourceExhausted
        )
      })

      const client = new FlightClient({ url: "http://localhost:8815" })
      const next = client.doPut(asyncIterable([]))[Symbol.asyncIterator]().next()

      await expect(next).rejects.toMatchObject({
        name: "FlightMessageSizeError",
        limit: "writeMaxBytes",
        limitBytes: 0xffffffff
      })
    })

    it("keeps a server's own resource_exhausted as FlightServerError", async () => {
      mockGetFlightInfo.mockRejectedValue(new ConnectError("quota spent", Code.ResourceExhausted))

      const client = new FlightClient({ url: "http://localhost:8815" })
      const rejection = client.getFlightInfo({ type: "path", path: ["test"] })

      await expect(rejection).rejects.toThrow(FlightServerError)
      await expect(rejection).rejects.toMatchObject({ code: "resource_exhausted" })
    })
  })

  describe("authProvider failures", () => {
    const missingFile = (): Error => new Error("ENOENT: no such file or directory")

    async function drain(stream: AsyncIterable<unknown>): Promise<void> {
      for await (const _ of stream) {
        // drain
      }
    }

    async function rejectionOf(run: () => Promise<unknown>): Promise<unknown> {
      try {
        await run()
      } catch (error) {
        return error
      }
      throw new Error("expected a rejection")
    }

    it("wraps a provider rejection on a unary call", async () => {
      const cause = missingFile()
      const client = new FlightClient({
        url: "http://localhost:8815",
        authProvider: async () => Promise.reject(cause)
      })

      const error = await rejectionOf(async () =>
        client.getFlightInfo({ type: "path", path: ["t"] })
      )

      expect(FlightAuthError.isError(error)).toBe(true)
      expect((error as FlightAuthError).message).toBe(
        "getFlightInfo failed: credential provider failed"
      )
      expect((error as FlightAuthError).cause).toBe(cause)
      expect(mockGetFlightInfo).not.toHaveBeenCalled()
    })

    it("wraps a provider that throws synchronously", async () => {
      const cause = missingFile()
      const client = new FlightClient({
        url: "http://localhost:8815",
        authProvider: () => {
          throw cause
        }
      })

      const error = await rejectionOf(async () => client.getSchema({ type: "path", path: ["t"] }))

      expect(FlightAuthError.isError(error)).toBe(true)
      expect((error as FlightAuthError).message).toBe(
        "getSchema failed: credential provider failed"
      )
      expect((error as FlightAuthError).cause).toBe(cause)
    })

    it("wraps a provider rejection on a streaming call", async () => {
      const cause = missingFile()
      const client = new FlightClient({
        url: "http://localhost:8815",
        authProvider: async () => Promise.reject(cause)
      })

      const error = await rejectionOf(async () => drain(client.listFlights()))

      expect(FlightAuthError.isError(error)).toBe(true)
      expect((error as FlightAuthError).message).toBe(
        "listFlights failed: credential provider failed"
      )
      expect((error as FlightAuthError).cause).toBe(cause)
      expect(mockListFlights).not.toHaveBeenCalled()
    })

    it("wraps a provider rejection on doPut", async () => {
      const cause = missingFile()
      const client = new FlightClient({
        url: "http://localhost:8815",
        authProvider: async () => Promise.reject(cause)
      })

      const error = await rejectionOf(async () => drain(client.doPut(asyncIterable([]))))

      expect((error as FlightAuthError).message).toBe("doPut failed: credential provider failed")
      expect((error as FlightAuthError).cause).toBe(cause)
    })

    it("wraps a provider rejection on authenticate", async () => {
      const cause = missingFile()
      const client = new FlightClient({
        url: "http://localhost:8815",
        authProvider: async () => Promise.reject(cause)
      })

      const error = await rejectionOf(async () => client.authenticate())

      expect((error as FlightAuthError).message).toBe(
        "authenticate failed: credential provider failed"
      )
      expect((error as FlightAuthError).cause).toBe(cause)
    })

    it("wraps a provider rejection on the unary re-auth path", async () => {
      const cause = missingFile()
      const provider = vi
        .fn()
        .mockResolvedValueOnce({ type: "bearer", token: "stale" })
        .mockRejectedValueOnce(cause)
      mockGetFlightInfo.mockRejectedValue(new ConnectError("token expired", Code.Unauthenticated))

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
      const error = await rejectionOf(async () =>
        client.getFlightInfo({ type: "path", path: ["t"] })
      )

      expect(FlightAuthError.isError(error)).toBe(true)
      expect((error as FlightAuthError).message).toBe(
        "getFlightInfo failed: credential provider failed"
      )
      expect((error as FlightAuthError).cause).toBe(cause)
      expect(mockGetFlightInfo).toHaveBeenCalledTimes(1)
    })

    it("wraps a provider rejection on the streaming re-auth path", async () => {
      const cause = missingFile()
      const provider = vi
        .fn()
        .mockResolvedValueOnce({ type: "bearer", token: "stale" })
        .mockRejectedValueOnce(cause)
      mockDoGet.mockImplementation(() => {
        throw new ConnectError("token expired", Code.Unauthenticated)
      })

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
      const error = await rejectionOf(async () =>
        drain(client.doGet({ ticket: new Uint8Array([1]) }))
      )

      expect(FlightAuthError.isError(error)).toBe(true)
      expect((error as FlightAuthError).message).toBe("doGet failed: credential provider failed")
      expect((error as FlightAuthError).cause).toBe(cause)
      expect(mockDoGet).toHaveBeenCalledTimes(1)
    })

    it("names each caller's operation when a failed refresh is shared", async () => {
      let rejectProvider: (error: Error) => void = () => undefined
      const cause = missingFile()
      const provider = vi.fn(
        async () =>
          new Promise<never>((_, reject) => {
            rejectProvider = reject
          })
      )
      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })

      const unary = rejectionOf(async () => client.getFlightInfo({ type: "path", path: ["t"] }))
      const stream = rejectionOf(async () => drain(client.listActions()))
      await vi.waitFor(() => {
        expect(provider).toHaveBeenCalledTimes(1)
      })
      rejectProvider(cause)

      expect(((await unary) as FlightAuthError).message).toBe(
        "getFlightInfo failed: credential provider failed"
      )
      expect(((await stream) as FlightAuthError).message).toBe(
        "listActions failed: credential provider failed"
      )
    })

    it("passes a handshake failure through unchanged", async () => {
      mockHandshake.mockReturnValue(asyncIterable([]))
      const client = new FlightClient({
        url: "http://localhost:8815",
        authProvider: () => ({ type: "basic", credentials: { username: "u", password: "p" } })
      })

      await expect(client.getFlightInfo({ type: "path", path: ["t"] })).rejects.toThrow(
        "handshake failed: no response from server"
      )
    })

    it("recovers once the provider resolves again", async () => {
      const provider = vi
        .fn()
        .mockRejectedValueOnce(missingFile())
        .mockResolvedValue({ type: "bearer", token: "fresh" })
      mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })

      await expect(client.getFlightInfo({ type: "path", path: ["t"] })).rejects.toThrow(
        FlightAuthError
      )
      await expect(client.getFlightInfo({ type: "path", path: ["t"] })).resolves.toEqual({
        flightDescriptor: {}
      })
    })
  })

  describe("static basic auth", () => {
    const options = {
      url: "http://localhost:8815",
      auth: { type: "basic" as const, credentials: { username: "u", password: "p" } }
    }
    const unauthenticated = (): InstanceType<typeof ConnectError> =>
      new ConnectError("session expired", Code.Unauthenticated)
    const tokensSent = (): (string | undefined)[] =>
      mockGetFlightInfo.mock.calls.map(
        (call) => (call[1] as { headers: Record<string, string> }).headers.Authorization
      )

    /** Every handshake opens the next numbered session. */
    function numberSessions(): void {
      let opened = 0
      mockHandshake.mockImplementation(() =>
        asyncIterable([
          { protocolVersion: 0n, payload: new TextEncoder().encode(`session-${String(++opened)}`) }
        ])
      )
    }

    it("handshakes before the first call, and only once", async () => {
      numberSessions()
      mockGetFlightInfo.mockResolvedValue({})
      const client = new FlightClient(options)

      await client.getFlightInfo({ type: "path", path: ["a"] })
      await client.getFlightInfo({ type: "path", path: ["b"] })

      expect(tokensSent()).toEqual(["Bearer session-1", "Bearer session-1"])
      expect(mockHandshake).toHaveBeenCalledTimes(1)
      expect(client.authenticated).toBe(true)
    })

    it("handshakes again and retries once when the session is rejected", async () => {
      numberSessions()
      mockGetFlightInfo.mockRejectedValueOnce(unauthenticated()).mockResolvedValue({})
      const client = new FlightClient(options)

      await client.getFlightInfo({ type: "path", path: ["a"] })

      expect(tokensSent()).toEqual(["Bearer session-1", "Bearer session-2"])
    })

    it("surfaces a second rejection as FlightAuthError", async () => {
      numberSessions()
      mockGetFlightInfo.mockRejectedValue(unauthenticated())
      const client = new FlightClient(options)

      await expect(client.getFlightInfo({ type: "path", path: ["a"] })).rejects.toBeInstanceOf(
        FlightAuthError
      )
      expect(mockGetFlightInfo).toHaveBeenCalledTimes(2)
    })

    it("shares one handshake between concurrent rejected calls", async () => {
      numberSessions()
      mockGetFlightInfo.mockImplementation(
        async (_descriptor: unknown, { headers }: { headers: Record<string, string> }) =>
          headers.Authorization === "Bearer session-1"
            ? Promise.reject(unauthenticated())
            : Promise.resolve({})
      )
      const client = new FlightClient(options)

      await Promise.all(
        ["a", "b", "c"].map(async (path) => client.getFlightInfo({ type: "path", path: [path] }))
      )

      expect(mockHandshake).toHaveBeenCalledTimes(2)
    })

    it("uses the session an explicit authenticate or handshake opened", async () => {
      numberSessions()
      mockGetFlightInfo.mockResolvedValue({})
      const client = new FlightClient(options)

      expect(await client.authenticate()).toBe("session-1")
      await client.getFlightInfo({ type: "path", path: ["a"] })
      expect(await client.authenticate()).toBe("session-2")
      await client.getFlightInfo({ type: "path", path: ["b"] })
      expect(tokensSent()).toEqual(["Bearer session-1", "Bearer session-2"])

      const other = new FlightClient(options)
      expect(await other.handshake(new Uint8Array([1]))).toBe("session-3")
      await other.getFlightInfo({ type: "path", path: ["c"] })
      expect(tokensSent().at(-1)).toBe("Bearer session-3")
      expect(mockHandshake).toHaveBeenCalledTimes(3)
    })

    /** Holds every handshake open until `release` is called, then opens numbered sessions. */
    function holdHandshakes(): { release: () => void } {
      let opened = 0
      let release!: () => void
      const gate = new Promise<void>((resolve) => {
        release = resolve
      })
      mockHandshake.mockImplementation(async function* () {
        await gate
        yield {
          protocolVersion: 0n,
          payload: new TextEncoder().encode(`session-${String(++opened)}`)
        }
      })
      return { release }
    }

    it("shares one handshake between concurrent authenticate calls", async () => {
      const { release } = holdHandshakes()
      const client = new FlightClient(options)

      const tokens = Promise.all([1, 2, 3, 4, 5].map(async () => client.authenticate()))
      release()

      expect(await tokens).toEqual(Array(5).fill("session-1"))
      expect(mockHandshake).toHaveBeenCalledTimes(1)
    })

    it("joins an explicit handshake to the one in flight and keeps its session", async () => {
      const { release } = holdHandshakes()
      mockGetFlightInfo.mockResolvedValue({})
      const client = new FlightClient(options)

      const refreshed = client.authenticate()
      const explicit = client.handshake()
      const joined = client.authenticate()
      release()

      expect(await Promise.all([refreshed, explicit, joined])).toEqual([
        "session-1",
        "session-1",
        "session-1"
      ])
      expect(mockHandshake).toHaveBeenCalledTimes(1)
      await client.getFlightInfo({ type: "path", path: ["a"] })
      expect(tokensSent()).toEqual(["Bearer session-1"])
    })

    it("runs its own handshake when the one it joined fails", async () => {
      let release!: () => void
      const gate = new Promise<void>((resolve) => {
        release = resolve
      })
      mockHandshake
        .mockImplementationOnce(async function* () {
          await gate
          yield* []
          throw new ConnectError("unavailable", Code.Unavailable)
        })
        .mockImplementationOnce(async function* () {
          yield await Promise.resolve({
            protocolVersion: 0n,
            payload: new TextEncoder().encode("session-2")
          })
        })
      const client = new FlightClient(options)

      const failed = client.authenticate()
      const explicit = client.handshake()
      release()

      await expect(failed).rejects.toBeInstanceOf(FlightError)
      expect(await explicit).toBe("session-2")
      expect(mockHandshake).toHaveBeenCalledTimes(2)
    })

    it("lets an explicit handshake lead and a refresh join it", async () => {
      const { release } = holdHandshakes()
      mockGetFlightInfo.mockResolvedValue({})
      const client = new FlightClient(options)

      const explicit = client.handshake()
      const joined = client.authenticate()
      const second = client.handshake()
      release()

      expect(await explicit).toBe("session-1")
      expect(await joined).toBe("session-1")
      expect(await second).toBe("session-1")
      expect(mockHandshake).toHaveBeenCalledTimes(1)
      await client.getFlightInfo({ type: "path", path: ["a"] })
      expect(tokensSent()).toEqual(["Bearer session-1"])
    })
  })

  describe("authProvider", () => {
    // The real rejection shape: ConnectError carries the numeric Code enum.
    const unauthenticated = (): InstanceType<typeof ConnectError> =>
      new ConnectError("token expired", Code.Unauthenticated)

    const authHeaderOf = (mock: typeof mockGetFlightInfo, call: number): string | undefined =>
      (mock.mock.calls[call]?.[1] as { headers: Record<string, string> } | undefined)?.headers
        .Authorization

    async function* failAfterFirst<T>(items: T[], error: Error): AsyncIterable<T> {
      for (const item of items) {
        yield await Promise.resolve(item)
      }
      throw error
    }

    it("resolves credentials before the first request", async () => {
      const provider = vi.fn(() => ({ type: "bearer" as const, token: "first-token" }))
      mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
      await client.getFlightInfo({ type: "path", path: ["t"] })

      expect(provider).toHaveBeenCalledTimes(1)
      expect(authHeaderOf(mockGetFlightInfo, 0)).toBe("Bearer first-token")
    })

    it("does not consult the provider again while the credential holds", async () => {
      const provider = vi.fn(() => ({ type: "bearer" as const, token: "cached" }))
      mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
      await client.getFlightInfo({ type: "path", path: ["a"] })
      await client.getFlightInfo({ type: "path", path: ["b"] })
      await client.getFlightInfo({ type: "path", path: ["c"] })

      expect(provider).toHaveBeenCalledTimes(1)
      expect(mockGetFlightInfo).toHaveBeenCalledTimes(3)
    })

    it("adopts a rotated credential on an existing client", async () => {
      const provider = vi
        .fn()
        .mockReturnValueOnce({ type: "bearer", token: "stale" })
        .mockReturnValueOnce({ type: "bearer", token: "rotated" })
      mockGetFlightInfo
        .mockRejectedValueOnce(unauthenticated())
        .mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
      const info = await client.getFlightInfo({ type: "path", path: ["t"] })

      expect(info).toEqual({ flightDescriptor: {} })
      expect(mockGetFlightInfo).toHaveBeenCalledTimes(2)
      expect(authHeaderOf(mockGetFlightInfo, 0)).toBe("Bearer stale")
      expect(authHeaderOf(mockGetFlightInfo, 1)).toBe("Bearer rotated")
    })

    it("neither refreshes nor retries a call the server does not permit", async () => {
      const provider = vi.fn(() => ({
        type: "basic" as const,
        credentials: { username: "u", password: "p" }
      }))
      mockHandshake.mockReturnValue(
        asyncIterable([{ protocolVersion: 0n, payload: new TextEncoder().encode("session") }])
      )
      const denied = new ConnectError("write access required", Code.PermissionDenied)
      mockGetFlightInfo.mockRejectedValue(denied)
      // eslint-disable-next-line require-yield -- refused before any message
      mockDoGet.mockImplementation(async function* () {
        await Promise.resolve()
        throw denied
      })

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
      await expect(client.getFlightInfo({ type: "path", path: ["t"] })).rejects.toBeInstanceOf(
        FlightPermissionError
      )
      await expect(
        (async () => {
          for await (const _ of client.doGet({ ticket: new Uint8Array([1]) })) {
            // drain
          }
        })()
      ).rejects.toBeInstanceOf(FlightPermissionError)

      expect(mockGetFlightInfo).toHaveBeenCalledTimes(1)
      expect(mockDoGet).toHaveBeenCalledTimes(1)
      expect(provider).toHaveBeenCalledTimes(1)
      expect(mockHandshake).toHaveBeenCalledTimes(1)
    })

    it("re-runs the handshake for basic credentials", async () => {
      const provider = vi.fn(() => ({
        type: "basic" as const,
        credentials: { username: "u", password: "p" }
      }))
      mockHandshake
        .mockReturnValueOnce(
          asyncIterable([{ protocolVersion: 0n, payload: new TextEncoder().encode("session-1") }])
        )
        .mockReturnValueOnce(
          asyncIterable([{ protocolVersion: 0n, payload: new TextEncoder().encode("session-2") }])
        )
      mockGetFlightInfo
        .mockRejectedValueOnce(unauthenticated())
        .mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
      await client.getFlightInfo({ type: "path", path: ["t"] })

      expect(mockHandshake).toHaveBeenCalledTimes(2)
      expect(authHeaderOf(mockGetFlightInfo, 0)).toBe("Bearer session-1")
      expect(authHeaderOf(mockGetFlightInfo, 1)).toBe("Bearer session-2")
    })

    it("keeps the previous session token on requests sent during a refresh", async () => {
      const provider = vi.fn(() => ({
        type: "basic" as const,
        credentials: { username: "u", password: "p" }
      }))
      let finishHandshake: () => void = () => undefined
      const handshakeGate = new Promise<void>((resolve) => {
        finishHandshake = resolve
      })
      async function* gatedSession(): AsyncIterable<{
        protocolVersion: bigint
        payload: Uint8Array
      }> {
        await handshakeGate
        yield { protocolVersion: 0n, payload: new TextEncoder().encode("session-2") }
      }
      mockHandshake
        .mockReturnValueOnce(
          asyncIterable([{ protocolVersion: 0n, payload: new TextEncoder().encode("session-1") }])
        )
        .mockImplementationOnce(gatedSession)
      mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
      await client.getFlightInfo({ type: "path", path: ["a"] })

      const refresh = client.authenticate()
      await vi.waitFor(() => {
        expect(mockHandshake).toHaveBeenCalledTimes(2)
      })
      await client.getFlightInfo({ type: "path", path: ["b"] })
      finishHandshake()
      await refresh
      await client.getFlightInfo({ type: "path", path: ["c"] })

      expect(authHeaderOf(mockGetFlightInfo, 1)).toBe("Bearer session-1")
      expect(authHeaderOf(mockGetFlightInfo, 2)).toBe("Bearer session-2")
      const refreshHeaders = (
        mockHandshake.mock.calls[1]?.[1] as { headers: Record<string, string> }
      ).headers
      expect(refreshHeaders.Authorization).toMatch(/^Basic /)
    })

    describe("while the first handshake has not succeeded", () => {
      const basic = {
        type: "basic" as const,
        credentials: { username: "u", password: "p" }
      }
      const session = (
        token: string
      ): AsyncIterable<{ protocolVersion: bigint; payload: Uint8Array }> =>
        asyncIterable([{ protocolVersion: 0n, payload: new TextEncoder().encode(token) }])

      async function put(client: InstanceType<typeof FlightClient>): Promise<void> {
        for await (const _ of client.doPut(asyncIterable([]))) {
          // drain
        }
      }

      it("holds unary calls and doPut until the session token arrives", async () => {
        const provider = vi.fn(() => basic)
        let finishHandshake: () => void = () => undefined
        const gate = new Promise<void>((resolve) => {
          finishHandshake = resolve
        })
        mockHandshake.mockImplementation(async function* () {
          await gate
          yield* session("session-1")
        })
        mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })
        mockDoPut.mockReturnValue(asyncIterable([]))

        const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
        const first = client.getFlightInfo({ type: "path", path: ["a"] })
        await vi.waitFor(() => {
          expect(mockHandshake).toHaveBeenCalled()
        })
        const second = client.getFlightInfo({ type: "path", path: ["b"] })
        const upload = put(client)
        await new Promise((resolve) => setTimeout(resolve, 10))
        expect(mockGetFlightInfo).not.toHaveBeenCalled()
        expect(mockDoPut).not.toHaveBeenCalled()

        finishHandshake()
        await Promise.all([first, second, upload])

        expect(authHeaderOf(mockGetFlightInfo, 0)).toBe("Bearer session-1")
        expect(authHeaderOf(mockGetFlightInfo, 1)).toBe("Bearer session-1")
        expect(authHeaderOf(mockDoPut, 0)).toBe("Bearer session-1")
        expect(provider).toHaveBeenCalledTimes(1)
        expect(mockHandshake).toHaveBeenCalledTimes(1)
      })

      it("resolves again for a doPut after the first handshake failed", async () => {
        const provider = vi.fn(() => basic)
        mockHandshake
          .mockImplementationOnce(() => {
            throw new ConnectError("connection refused", Code.Unavailable)
          })
          .mockReturnValueOnce(session("session-1"))
        mockDoPut.mockReturnValue(asyncIterable([]))

        const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
        await expect(put(client)).rejects.toBeInstanceOf(FlightConnectionError)
        expect(client.authenticated).toBe(false)
        expect(mockDoPut).not.toHaveBeenCalled()

        await put(client)
        expect(provider).toHaveBeenCalledTimes(2)
        expect(authHeaderOf(mockDoPut, 0)).toBe("Bearer session-1")
        expect(client.authenticated).toBe(true)
      })
    })

    it("sends no static bearer token once the provider resolves to none", async () => {
      mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })
      mockHandshake.mockReturnValue(
        asyncIterable([{ protocolVersion: 0n, payload: new TextEncoder().encode("session") }])
      )

      const client = new FlightClient({
        url: "http://localhost:8815",
        auth: { type: "bearer", token: "T0" },
        authProvider: () => ({ type: "none" })
      })
      await client.getFlightInfo({ type: "path", path: ["t"] })
      await client.handshake(new Uint8Array([1]))

      expect(authHeaderOf(mockGetFlightInfo, 0)).toBeUndefined()
      const handshakeHeaders = (
        mockHandshake.mock.calls[0]?.[1] as { headers: Record<string, string> }
      ).headers
      expect(Object.values(handshakeHeaders)).not.toContain("Bearer T0")
    })

    it("sends no static bearer token once the provider resolves to basic", async () => {
      mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })
      mockHandshake.mockReturnValue(
        asyncIterable([{ protocolVersion: 0n, payload: new TextEncoder().encode("session") }])
      )

      const client = new FlightClient({
        url: "http://localhost:8815",
        auth: { type: "bearer", token: "T0" },
        authProvider: () => ({
          type: "basic",
          credentials: { username: "u", password: "p" }
        })
      })
      await client.getFlightInfo({ type: "path", path: ["t"] })

      const handshakeHeaders = (
        mockHandshake.mock.calls[0]?.[1] as { headers: Record<string, string> }
      ).headers
      expect(Object.values(handshakeHeaders)).not.toContain("Bearer T0")
      expect(authHeaderOf(mockGetFlightInfo, 0)).toBe("Bearer session")
    })

    it("retries exactly once, then surfaces the rejection", async () => {
      const provider = vi.fn(() => ({ type: "bearer" as const, token: "no-good" }))
      mockGetFlightInfo.mockRejectedValue(unauthenticated())

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })

      await expect(client.getFlightInfo({ type: "path", path: ["t"] })).rejects.toThrow(
        FlightAuthError
      )
      expect(mockGetFlightInfo).toHaveBeenCalledTimes(2)
      expect(provider).toHaveBeenCalledTimes(2)
    })

    it("does not retry errors that are not auth failures", async () => {
      const provider = vi.fn(() => ({ type: "bearer" as const, token: "fine" }))
      mockGetFlightInfo.mockRejectedValue(new ConnectError("boom", Code.Internal))

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })

      await expect(client.getFlightInfo({ type: "path", path: ["t"] })).rejects.toThrow(
        FlightServerError
      )
      expect(mockGetFlightInfo).toHaveBeenCalledTimes(1)
    })

    it("does not retry when no provider is configured", async () => {
      mockGetFlightInfo.mockRejectedValue(unauthenticated())

      const client = new FlightClient({
        url: "http://localhost:8815",
        auth: { type: "bearer", token: "static" }
      })

      await expect(client.getFlightInfo({ type: "path", path: ["t"] })).rejects.toThrow(
        FlightAuthError
      )
      expect(mockGetFlightInfo).toHaveBeenCalledTimes(1)
    })

    it("coalesces concurrent rejections into a single refresh", async () => {
      const provider = vi.fn(() => ({ type: "bearer" as const, token: "shared" }))
      mockGetFlightInfo
        .mockRejectedValueOnce(unauthenticated())
        .mockRejectedValueOnce(unauthenticated())
        .mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
      await Promise.all([
        client.getFlightInfo({ type: "path", path: ["a"] }),
        client.getFlightInfo({ type: "path", path: ["b"] })
      ])

      // One eager resolve plus one shared refresh, not one refresh per rejection
      expect(provider).toHaveBeenCalledTimes(2)
    })

    it("retries a stream rejected before its first message", async () => {
      const provider = vi.fn(() => ({ type: "bearer" as const, token: "t" }))
      mockListFlights
        .mockImplementationOnce(() => {
          throw unauthenticated()
        })
        .mockImplementation(() => asyncIterable([{ flightDescriptor: { path: ["a"] } }]))

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
      const seen: unknown[] = []
      for await (const info of client.listFlights()) {
        seen.push(info)
      }

      expect(seen).toHaveLength(1)
      expect(mockListFlights).toHaveBeenCalledTimes(2)
    })

    it("does not retry a stream that has already delivered messages", async () => {
      const provider = vi.fn(() => ({ type: "bearer" as const, token: "t" }))
      mockListFlights.mockImplementation(() =>
        failAfterFirst([{ flightDescriptor: { path: ["a"] } }], unauthenticated())
      )

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
      const seen: unknown[] = []

      await expect(async () => {
        for await (const info of client.listFlights()) {
          seen.push(info)
        }
      }).rejects.toThrow(FlightAuthError)

      expect(seen).toHaveLength(1)
      expect(mockListFlights).toHaveBeenCalledTimes(1)
      // Refreshed all the same, for the next call
      expect(provider).toHaveBeenCalledTimes(2)
    })

    describe("rejections that arrive after a refresh", () => {
      const sleep = async (ms: number): Promise<void> =>
        new Promise((resolve) => setTimeout(resolve, ms))
      const paths = [0, 15, 30, 45]

      /** A bearer provider that issues `p-1`, `p-2`, and so on. */
      function bearerProvider(): ReturnType<typeof vi.fn<() => AuthOptions>> {
        let issued = 0
        return vi.fn((): AuthOptions => ({ type: "bearer", token: `p-${String(++issued)}` }))
      }

      /** A basic provider whose every handshake opens the next numbered session. */
      function basicProvider(): ReturnType<typeof vi.fn<() => AuthOptions>> {
        let opened = 0
        mockHandshake.mockImplementation(() =>
          asyncIterable([
            {
              protocolVersion: 0n,
              payload: new TextEncoder().encode(`p-${String(++opened)}`)
            }
          ])
        )
        return vi.fn(
          (): AuthOptions => ({ type: "basic", credentials: { username: "u", password: "p" } })
        )
      }

      /** Rejects a call sent with `p-1` once its path's delay has passed, else answers. */
      function rejectFirstTokenAfter(): void {
        mockGetFlightInfo.mockImplementation(
          async (
            descriptor: { path: string[] },
            { headers }: { headers: Record<string, string> }
          ) => {
            if (headers.Authorization === "Bearer p-1") {
              await sleep(Number(descriptor.path[0]))
              throw unauthenticated()
            }
            return {}
          }
        )
        mockListFlights.mockImplementation(
          (
            criteria: { expression: Uint8Array },
            { headers }: { headers: Record<string, string> }
          ) =>
            (async function* () {
              if (headers.Authorization === "Bearer p-1") {
                await sleep(Number(new TextDecoder().decode(criteria.expression)))
                throw unauthenticated()
              }
              yield await Promise.resolve({ flightDescriptor: { path: ["a"] } })
            })()
        )
      }

      async function listAll(
        client: InstanceType<typeof FlightClient>,
        delay: number
      ): Promise<void> {
        for await (const _ of client.listFlights({
          expression: new TextEncoder().encode(String(delay))
        })) {
          // drain
        }
      }

      it.each([
        ["bearer", bearerProvider, 0],
        ["basic", basicProvider, 2]
      ] as const)(
        "refreshes %s credentials once for unary calls rejected one after another",
        async (_, makeProvider, handshakes) => {
          const provider = makeProvider()
          rejectFirstTokenAfter()
          const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })

          await Promise.all(
            paths.map(async (delay) =>
              client.getFlightInfo({ type: "path", path: [String(delay)] })
            )
          )

          expect(provider).toHaveBeenCalledTimes(2)
          expect(mockHandshake).toHaveBeenCalledTimes(handshakes)
          expect(mockGetFlightInfo).toHaveBeenCalledTimes(paths.length * 2)
        }
      )

      it.each([
        ["bearer", bearerProvider, 0],
        ["basic", basicProvider, 2]
      ] as const)(
        "refreshes %s credentials once for streams rejected one after another",
        async (_, makeProvider, handshakes) => {
          const provider = makeProvider()
          rejectFirstTokenAfter()
          const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })

          await Promise.all(paths.map(async (delay) => listAll(client, delay)))

          expect(provider).toHaveBeenCalledTimes(2)
          expect(mockHandshake).toHaveBeenCalledTimes(handshakes)
          expect(mockListFlights).toHaveBeenCalledTimes(paths.length * 2)
        }
      )
    })

    describe("a doPut whose token has expired", () => {
      /** A server that accepts only `valid`, on every DoPut. */
      function acceptOnly(valid: string): void {
        // eslint-disable-next-line require-yield -- acknowledges nothing
        mockDoPut.mockImplementation(async function* (
          data: AsyncIterable<unknown>,
          { headers }: { headers: Record<string, string> }
        ) {
          for await (const _ of data) {
            // drain
          }
          if (headers.Authorization !== `Bearer ${valid}`) {
            throw unauthenticated()
          }
        })
      }

      function rotatingProvider(): ReturnType<
        typeof vi.fn<() => { type: "bearer"; token: string }>
      > {
        let issued = 0
        return vi.fn(() => ({ type: "bearer" as const, token: `p-${String(++issued)}` }))
      }

      async function put(
        client: InstanceType<typeof FlightClient>,
        data: AsyncIterable<FlightData> = asyncIterable([])
      ): Promise<void> {
        for await (const _ of client.doPut(data)) {
          // drain
        }
      }

      it("refreshes for the next doPut, and never replays the stream", async () => {
        const provider = rotatingProvider()
        acceptOnly("p-2")
        const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
        const opened = vi.fn()
        const upload = {
          [Symbol.asyncIterator]: () => {
            opened()
            return asyncIterable<FlightData>([])[Symbol.asyncIterator]()
          }
        }

        await expect(put(client, upload)).rejects.toBeInstanceOf(FlightAuthError)
        expect(provider).toHaveBeenCalledTimes(2)
        expect(opened).toHaveBeenCalledTimes(1)
        expect(mockDoPut).toHaveBeenCalledTimes(1)

        await put(client)
        expect(provider).toHaveBeenCalledTimes(2)
      })

      it("refreshes for the next Flight SQL update", async () => {
        const provider = rotatingProvider()
        acceptOnly("p-2")
        const client = new FlightSqlClient(
          new FlightClient({ url: "http://localhost:8815", authProvider: provider })
        )

        await expect(client.executeUpdate("DELETE FROM t")).rejects.toBeInstanceOf(FlightAuthError)
        await client.executeUpdate("DELETE FROM t")
        expect(provider).toHaveBeenCalledTimes(2)
      })

      it("refreshes once for rejections that arrive together or late", async () => {
        const provider = rotatingProvider()
        let release: () => void = () => undefined
        const late = new Promise<void>((resolve) => {
          release = resolve
        })
        acceptOnly("p-2")
        const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })
        async function* slow(): AsyncIterable<FlightData> {
          await late
          yield* []
        }

        const straggler = put(client, slow())
        const results = await Promise.allSettled([put(client), put(client)])
        expect(results.map(({ status }) => status)).toEqual(["rejected", "rejected"])
        release()
        await expect(straggler).rejects.toBeInstanceOf(FlightAuthError)

        // Once at first use and once for all three rejections
        expect(provider).toHaveBeenCalledTimes(2)
      })
    })

    it("does not retry doPut, whose input stream cannot be replayed", async () => {
      const provider = vi.fn(() => ({ type: "bearer" as const, token: "t" }))
      mockDoPut.mockImplementation(() => {
        throw unauthenticated()
      })

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })

      await expect(async () => {
        for await (const _ of client.doPut(asyncIterable([]))) {
          // drain
        }
      }).rejects.toThrow(FlightAuthError)

      expect(mockDoPut).toHaveBeenCalledTimes(1)
    })

    it("re-resolves through the provider when authenticate is called", async () => {
      const provider = vi
        .fn()
        .mockReturnValueOnce({ type: "bearer", token: "old" })
        .mockReturnValueOnce({ type: "bearer", token: "new" })

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })

      expect(await client.authenticate()).toBe("old")
      expect(await client.authenticate()).toBe("new")
      expect(client.authenticated).toBe(true)
    })

    it("takes precedence over static auth", async () => {
      const provider = vi.fn(() => ({ type: "bearer" as const, token: "from-provider" }))
      mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({
        url: "http://localhost:8815",
        auth: { type: "bearer", token: "from-static" },
        authProvider: provider
      })
      await client.getFlightInfo({ type: "path", path: ["t"] })

      expect(authHeaderOf(mockGetFlightInfo, 0)).toBe("Bearer from-provider")
    })

    it("sends no credentials when the provider resolves to none", async () => {
      const provider = vi.fn(() => ({ type: "none" as const }))
      mockGetFlightInfo.mockResolvedValue({ flightDescriptor: {} })

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })

      expect(await client.authenticate()).toBeUndefined()
      await client.getFlightInfo({ type: "path", path: ["t"] })

      expect(authHeaderOf(mockGetFlightInfo, 0)).toBeUndefined()
      expect(client.authenticated).toBe(false)
    })

    it("surfaces a stream rejection that survives the retry", async () => {
      const provider = vi.fn(() => ({ type: "bearer" as const, token: "t" }))
      mockListFlights.mockImplementation(() => {
        throw unauthenticated()
      })

      const client = new FlightClient({ url: "http://localhost:8815", authProvider: provider })

      await expect(async () => {
        for await (const _ of client.listFlights()) {
          // drain
        }
      }).rejects.toThrow(FlightAuthError)

      expect(mockListFlights).toHaveBeenCalledTimes(2)
    })
  })
})
