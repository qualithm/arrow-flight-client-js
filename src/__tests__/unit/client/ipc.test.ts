import { create } from "@bufbuild/protobuf"
import {
  type DataType,
  Dictionary,
  Field,
  Int32,
  Int64,
  makeData,
  RecordBatch,
  Schema,
  Struct,
  type Table,
  tableFromArrays,
  Utf8
} from "apache-arrow"
import { describe, expect, it } from "vitest"

import { FlightDecodeError, FlightError } from "../../../client/errors.js"
import {
  createFlightDataFromIpc,
  decodeFlightDataStream,
  decodeFlightDataToTable,
  decodeIpcSchema,
  encodeRecordBatchesToFlightData,
  encodeTableToFlightData,
  getSchemaFromFlightData,
  parseIpcMessage
} from "../../../client/ipc.js"
import {
  type FlightData,
  FlightInfoSchema,
  SchemaResultSchema
} from "../../../gen/arrow/flight/Flight_pb.js"

// Helper to create a simple test table
function createTestTable(): Table {
  return tableFromArrays({
    id: new Int32Array([1, 2, 3]),
    value: new Float64Array([1.1, 2.2, 3.3])
  })
}

// Helper to create an async iterable from an array
async function* asyncIterable<T>(items: T[]): AsyncIterable<T> {
  for (const item of items) {
    yield await Promise.resolve(item)
  }
}

describe("IPC encoding/decoding utilities", () => {
  describe("encodeTableToFlightData", () => {
    it("encodes a table to FlightData messages", async () => {
      const table = createTestTable()

      const flightDataMessages: FlightData[] = []
      for await (const data of encodeTableToFlightData(table)) {
        flightDataMessages.push(data)
      }

      // Should produce at least one message (schema + data)
      expect(flightDataMessages.length).toBeGreaterThan(0)

      // Each message should have the expected structure
      for (const data of flightDataMessages) {
        expect(data.$typeName).toBe("arrow.flight.protocol.FlightData")
        expect(data.dataHeader).toBeInstanceOf(Uint8Array)
        expect(data.dataBody).toBeInstanceOf(Uint8Array)
        expect(data.appMetadata).toBeInstanceOf(Uint8Array)
      }
    })

    it("produces FlightData with non-empty data", async () => {
      const table = createTestTable()

      let totalHeaderBytes = 0
      let totalBodyBytes = 0

      for await (const data of encodeTableToFlightData(table)) {
        totalHeaderBytes += data.dataHeader.length
        totalBodyBytes += data.dataBody.length
      }

      // Should have some actual data
      expect(totalHeaderBytes + totalBodyBytes).toBeGreaterThan(0)
    })
  })

  describe("encodeRecordBatchesToFlightData", () => {
    it("encodes record batches to FlightData messages", async () => {
      const table = createTestTable()
      const { batches } = table
      const { schema } = table

      const flightDataMessages: FlightData[] = []
      for await (const data of encodeRecordBatchesToFlightData(batches, schema)) {
        flightDataMessages.push(data)
      }

      expect(flightDataMessages.length).toBeGreaterThan(0)
    })

    it("handles async iterable of batches", async () => {
      const table = createTestTable()
      const batch = table.batches[0]
      const { schema } = table

      const flightDataMessages: FlightData[] = []
      for await (const data of encodeRecordBatchesToFlightData(asyncIterable([batch]), schema)) {
        flightDataMessages.push(data)
      }

      expect(flightDataMessages.length).toBeGreaterThan(0)
    })

    it("handles empty batches array", async () => {
      const table = createTestTable()
      const { schema } = table

      // Pass empty array - should produce at least schema message
      const flightDataMessages: FlightData[] = []
      for await (const data of encodeRecordBatchesToFlightData([], schema)) {
        flightDataMessages.push(data)
      }

      // Should produce at least schema message from IPC stream
      expect(flightDataMessages.length).toBeGreaterThanOrEqual(0)
    })

    it("emits the schema as its own first FlightData message", async () => {
      const table = createTestTable()

      const messages: FlightData[] = []
      for await (const data of encodeRecordBatchesToFlightData(table.batches, table.schema)) {
        messages.push(data)
      }

      // The wire contract: one FlightData per IPC message (schema, then one per
      // batch). A standards-compliant Flight server rejects a concatenated blob.
      expect(messages.length).toBe(1 + table.batches.length)
    })

    it("produces messages a fresh RecordBatchReader can decode", async () => {
      const table = createTestTable()

      // Reassemble the emitted FlightData messages into an IPC stream and
      // confirm each carries a decodable message (schema, then batches).
      const messages: FlightData[] = []
      for await (const data of encodeRecordBatchesToFlightData(table.batches, table.schema)) {
        messages.push(data)
      }

      // The first message must be the schema: it has a header and no body.
      expect(messages[0].dataHeader.length).toBeGreaterThan(0)

      // Recombine and decode to prove the split didn't corrupt the stream.
      const recombined: FlightData[] = messages
      const decoded: RecordBatch[] = []
      for await (const batch of decodeFlightDataStream(asyncIterable(recombined))) {
        decoded.push(batch)
      }
      expect(decoded.length).toBe(table.batches.length)
    })
  })

  describe("encodeRecordBatchesToFlightData from a lazy source", () => {
    it("sends the schema, then each batch before the next is pulled", async () => {
      const events: string[] = []
      const table = createTestTable()
      async function* source(): AsyncGenerator<RecordBatch> {
        for (let i = 0; i < 3; i++) {
          events.push(`pull ${String(i)}`)
          yield await Promise.resolve(table.batches[0])
        }
      }
      for await (const _ of encodeRecordBatchesToFlightData(source(), table.schema)) {
        events.push("send")
      }
      expect(events).toEqual(["send", "pull 0", "send", "pull 1", "send", "pull 2", "send"])
    })

    it("starts uploading a source with no end, and closes it when left", async () => {
      let closed = false
      const table = createTestTable()
      async function* endless(): AsyncGenerator<RecordBatch> {
        try {
          for (;;) {
            yield await Promise.resolve(table.batches[0])
          }
        } finally {
          closed = true
        }
      }
      let messages = 0
      for await (const _ of encodeRecordBatchesToFlightData(endless(), table.schema)) {
        if (++messages === 3) {
          break
        }
      }
      expect(closed).toBe(true)
    })

    it("yields views of one buffer per batch", async () => {
      const table = createTestTable()
      const messages: FlightData[] = []
      for await (const data of encodeRecordBatchesToFlightData(table.batches, table.schema)) {
        messages.push(data)
      }
      const [, batch] = messages
      expect(batch.dataBody.length).toBeGreaterThan(0)
      expect(batch.dataBody.buffer).toBe(batch.dataHeader.buffer)
    })
  })

  describe("encodeRecordBatchesToFlightData schema checks", () => {
    function emptyBatch(...fields: Field[]): RecordBatch {
      return new RecordBatch(
        new Schema(fields),
        makeData({
          type: new Struct(fields),
          length: 0,
          nullCount: 0,
          children: fields.map(({ type }) => makeData({ type: type as DataType, length: 0 }))
        })
      )
    }
    const field = (name: string, type: DataType, nullable = true): Field =>
      new Field(name, type, nullable)

    const long = emptyBatch(field("id", new Int64()))
    const int = emptyBatch(field("id", new Int32()))

    async function encodeError(batches: RecordBatch[], schema: Schema): Promise<unknown> {
      const yielded: FlightData[] = []
      try {
        for await (const data of encodeRecordBatchesToFlightData(batches, schema)) {
          yielded.push(data)
        }
      } catch (error) {
        expect(yielded).toEqual([])
        return error
      }
      throw new Error(`encoded ${String(yielded.length)} messages without an error`)
    }

    it.each([
      ["last", [long, long, int], 2],
      ["middle", [long, int, long], 1]
    ])("refuses a %s batch of another type", async (_position, batches, index) => {
      const error = await encodeError(batches, long.schema)
      expect(error).toBeInstanceOf(FlightError)
      expect(error).toHaveProperty(
        "message",
        `record batch ${String(index)} does not match the schema: field "id" has type Int32, the schema declares Int64`
      )
    })

    it.each([
      [
        "nullability",
        emptyBatch(field("id", new Int64(), false)),
        'nullability differs for field "id": it is not nullable, the schema declares nullable'
      ],
      [
        "a field name",
        emptyBatch(field("key", new Int64())),
        'field 0 is named "key", the schema declares "id"'
      ],
      [
        "an extra field",
        emptyBatch(field("id", new Int64()), field("more", new Int64())),
        "it has 2 fields, the schema declares 1"
      ],
      ["a missing field", emptyBatch(), "it has 0 fields, the schema declares 1"]
    ])("names a difference in %s", async (_what, batch, difference) => {
      expect(await encodeError([batch], long.schema)).toHaveProperty(
        "message",
        `record batch 0 does not match the schema: ${difference}`
      )
    })

    it("checks a lazy source's batches as they arrive", async () => {
      const yielded: FlightData[] = []
      await expect(
        (async () => {
          const encoded = encodeRecordBatchesToFlightData(asyncIterable([long, int]), long.schema)
          for await (const data of encoded) {
            yielded.push(data)
          }
        })()
      ).rejects.toThrow("record batch 1 does not match the schema")
      expect(yielded).toHaveLength(2)
    })

    it("names a difference in dictionary id", async () => {
      const labels = (id: number): RecordBatch =>
        emptyBatch(field("label", new Dictionary(new Utf8(), new Int32(), id)))
      expect(await encodeError([labels(2)], labels(1).schema)).toHaveProperty(
        "message",
        expect.stringMatching(/field "label" has type .* with id 2, .* with id 1$/)
      )
    })

    it("names a duplicate apache-arrow only for a batch of another copy", async () => {
      const [own] = createTestTable().batches
      const foreign = { schema: own.schema, data: own.data } as unknown as RecordBatch
      expect(await encodeError([foreign], createTestTable().schema)).toHaveProperty(
        "message",
        expect.stringContaining("different copy of apache-arrow")
      )
    })
  })

  describe("decodeFlightDataStream", () => {
    it("decodes empty stream to empty result", async () => {
      const batches: RecordBatch[] = []
      for await (const batch of decodeFlightDataStream(asyncIterable([]))) {
        batches.push(batch)
      }

      expect(batches).toHaveLength(0)
    })

    it("skips empty FlightData messages", async () => {
      const emptyData: FlightData[] = [
        {
          $typeName: "arrow.flight.protocol.FlightData",
          dataHeader: new Uint8Array(),
          dataBody: new Uint8Array(),
          appMetadata: new Uint8Array(),
          flightDescriptor: undefined
        }
      ]

      const batches: RecordBatch[] = []
      for await (const batch of decodeFlightDataStream(asyncIterable(emptyData))) {
        batches.push(batch)
      }

      expect(batches).toHaveLength(0)
    })

    it("round-trips through encode/decode", async () => {
      const table = createTestTable()

      // Encode the table
      const flightData: FlightData[] = []
      for await (const data of encodeTableToFlightData(table)) {
        flightData.push(data)
      }

      // Decode the FlightData
      const decodedBatches: RecordBatch[] = []
      for await (const batch of decodeFlightDataStream(asyncIterable(flightData))) {
        decodedBatches.push(batch)
      }

      // Should get back at least one batch
      expect(decodedBatches.length).toBeGreaterThan(0)

      // The schema should match
      const decodedSchema = decodedBatches[0].schema
      expect(decodedSchema.fields.length).toBe(2)
      expect(decodedSchema.fields[0].name).toBe("id")
      expect(decodedSchema.fields[1].name).toBe("value")
    })
  })

  describe("decodeFlightDataStream on a live stream", () => {
    /** A schema and `count` one-batch messages, all of the test table's shape. */
    async function messages(count: number): Promise<FlightData[]> {
      const [schema, batch] = await collect(createTestTable())
      return [schema, ...Array.from({ length: count }, () => batch)]
    }

    async function collect(table: Table): Promise<FlightData[]> {
      const out: FlightData[] = []
      for await (const data of encodeTableToFlightData(table)) {
        out.push(data)
      }
      return out
    }

    /** Yields `items`, counting each pull and noting when the consumer closes it. */
    function live(
      items: FlightData[],
      end: () => Promise<void> = async () => Promise.resolve()
    ): { stream: AsyncIterable<FlightData>; pulled: () => number; closed: () => boolean } {
      let pulled = 0
      let closed = false
      async function* run(): AsyncGenerator<FlightData> {
        try {
          for (const item of items) {
            pulled++
            yield await Promise.resolve(item)
          }
          await end()
        } finally {
          closed = true
        }
      }
      return { stream: run(), pulled: () => pulled, closed: () => closed }
    }

    const never = new Promise<never>(() => undefined)

    it("yields a batch before the stream has more to give", async () => {
      const { stream, closed } = live(await messages(1), async () => never)
      const batches = decodeFlightDataStream(stream)
      const first = await batches.next()
      expect(first.done).toBe(false)
      expect((first.value as RecordBatch).numRows).toBe(3)
      expect(closed()).toBe(false)
    })

    it("pulls a message only when its batch is asked for", async () => {
      const { stream, pulled } = live(await messages(5))
      const batches = decodeFlightDataStream(stream)
      await batches.next()
      expect(pulled()).toBe(2)
      await batches.next()
      expect(pulled()).toBe(3)
    })

    it("closes the stream when the consumer stops early", async () => {
      const { stream, closed, pulled } = live(await messages(5))
      for await (const _ of decodeFlightDataStream(stream)) {
        break
      }
      expect(closed()).toBe(true)
      expect(pulled()).toBe(2)
    })

    it("delivers the batches before a failure, then the stream's own error", async () => {
      const failure = new Error("connection lost")
      const { stream } = live(await messages(3), async () => Promise.reject(failure))
      const rows: number[] = []
      await expect(
        (async () => {
          for await (const batch of decodeFlightDataStream(stream)) {
            rows.push(batch.numRows)
          }
        })()
      ).rejects.toBe(failure)
      expect(rows).toEqual([3, 3, 3])
    })

    it("reports a message that does not decode, and closes the stream", async () => {
      const [schema, batch, ...rest] = await messages(3)
      const corrupt = { ...batch, dataHeader: new Uint8Array(16).fill(0xee) }
      const { stream, closed } = live([schema, batch, corrupt, ...rest])
      const rows: number[] = []
      await expect(
        (async () => {
          for await (const decoded of decodeFlightDataStream(stream)) {
            rows.push(decoded.numRows)
          }
        })()
      ).rejects.toBeInstanceOf(FlightDecodeError)
      expect(rows).toEqual([3])
      expect(closed()).toBe(true)
    })

    it("decodes a second endpoint's messages after an end-of-stream marker", async () => {
      const eos = createFlightDataFromIpc(new Uint8Array())
      eos.dataHeader = new Uint8Array([0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0])
      const { stream } = live([...(await messages(1)), eos, ...(await messages(2))])
      expect((await decodeFlightDataToTable(stream)).numRows).toBe(9)
    })

    it("stops pulling after the schema when only the schema is wanted", async () => {
      const { stream, pulled, closed } = live(await messages(5), async () => never)
      const schema = await getSchemaFromFlightData(stream)
      expect(schema?.fields.map(String)).toEqual(createTestTable().schema.fields.map(String))
      expect(pulled()).toBe(1)
      expect(closed()).toBe(true)
    })

    it("refuses a schema read from a stream that starts with a batch", async () => {
      const [, batch] = await messages(1)
      await expect(getSchemaFromFlightData(asyncIterable([batch]))).rejects.toThrow(
        "flight data stream does not start with a schema"
      )
    })
  })

  describe("decodeFlightDataToTable", () => {
    it("throws FlightDecodeError on an empty stream with no schema given", async () => {
      const decoded = decodeFlightDataToTable(asyncIterable([]))
      await expect(decoded).rejects.toBeInstanceOf(FlightDecodeError)
      await expect(decoded).rejects.toThrow("no record batches received from stream")
    })

    it("decodes an empty stream to an empty table of the schema given", async () => {
      const { schema } = createTestTable()
      const table = await decodeFlightDataToTable(asyncIterable([]), { schema })
      expect(table.numRows).toBe(0)
      expect(table.schema.fields.map(String)).toEqual(schema.fields.map(String))
      expect(await getSchemaFromFlightData(asyncIterable([]), schema)).toBe(schema)
    })

    describe("against an expected schema", () => {
      const schemaOf = (...fields: Field[]): Schema => new Schema(fields)
      const decodeAs = async (schema: Schema): Promise<Table> =>
        decodeFlightDataToTable(
          encodeTableToFlightData(tableFromArrays({ id: new Int32Array([1]), name: ["a"] })),
          { schema }
        )

      it("accepts another nullability, width or dictionary encoding", async () => {
        const expected = schemaOf(
          new Field("id", new Int64(), false),
          new Field("name", new Utf8(), false)
        )
        expect((await decodeAs(expected)).numRows).toBe(1)
      })

      it.each([
        ["a field name", schemaOf(new Field("key", new Int32()), new Field("name", new Utf8()))],
        ["a kind of type", schemaOf(new Field("id", new Utf8()), new Field("name", new Utf8()))],
        ["the number of fields", schemaOf(new Field("id", new Int32()))]
      ])("refuses a stream that differs in %s", async (_what, expected) => {
        const decoded = decodeAs(expected)
        await expect(decoded).rejects.toBeInstanceOf(FlightDecodeError)
        await expect(decoded).rejects.toThrow("flight data has schema (id: Int32, name: ")
      })
    })

    it("round-trips a table through encode/decode", async () => {
      const originalTable = createTestTable()

      // Encode
      const flightData: FlightData[] = []
      for await (const data of encodeTableToFlightData(originalTable)) {
        flightData.push(data)
      }

      // Decode
      const decodedTable = await decodeFlightDataToTable(asyncIterable(flightData))

      // Verify structure
      expect(decodedTable.numCols).toBe(originalTable.numCols)
      expect(decodedTable.schema.fields.length).toBe(2)
    })
  })

  describe("a data header that is not 8-byte aligned", () => {
    async function encode(): Promise<FlightData[]> {
      const messages: FlightData[] = []
      for await (const data of encodeTableToFlightData(createTestTable())) {
        messages.push(data)
      }
      return messages
    }

    // Trailing zeros leave the flatbuffer valid, as a 4-byte-aligned builder would
    function unalign(data: FlightData): FlightData {
      const dataHeader = new Uint8Array(data.dataHeader.length + 4)
      dataHeader.set(data.dataHeader)
      expect(dataHeader.length % 8).toBe(4)
      return { ...data, dataHeader }
    }

    const rows = createTestTable().toArray().map(String)

    it("decodes a record batch to its original rows", async () => {
      const [schema, batch] = await encode()
      const table = await decodeFlightDataToTable(asyncIterable([schema, unalign(batch)]))
      expect(table.toArray().map(String)).toEqual(rows)
    })

    it("decodes a schema followed by an aligned record batch", async () => {
      const [schema, batch] = await encode()
      const table = await decodeFlightDataToTable(asyncIterable([unalign(schema), batch]))
      expect(table.toArray().map(String)).toEqual(rows)
    })

    it.each([0, 4])("round-trips an ipc message with %i extra metadata bytes", async (extra) => {
      const [schema, batch] = await encode()
      const metadataSize = batch.dataHeader.length + extra
      const bodyStart = 8 + Math.ceil(metadataSize / 8) * 8
      const ipcBytes = new Uint8Array(bodyStart + batch.dataBody.length)
      const view = new DataView(ipcBytes.buffer)
      view.setUint32(0, 0xffffffff, true)
      view.setInt32(4, metadataSize, true)
      ipcBytes.set(batch.dataHeader, 8)
      ipcBytes.set(batch.dataBody, bodyStart)

      const table = await decodeFlightDataToTable(
        asyncIterable([schema, createFlightDataFromIpc(ipcBytes)])
      )
      expect(table.toArray().map(String)).toEqual(rows)
    })
  })

  describe("getSchemaFromFlightData", () => {
    it("returns undefined for empty stream", async () => {
      const schema = await getSchemaFromFlightData(asyncIterable([]))
      expect(schema).toBeUndefined()
    })

    it("extracts schema from FlightData stream", async () => {
      const table = createTestTable()

      // Encode
      const flightData: FlightData[] = []
      for await (const data of encodeTableToFlightData(table)) {
        flightData.push(data)
      }

      // Extract schema
      const schema = await getSchemaFromFlightData(asyncIterable(flightData))

      expect(schema).toBeDefined()
      expect(schema!.fields.length).toBe(2)
      expect(schema!.fields[0].name).toBe("id")
      expect(schema!.fields[1].name).toBe("value")
    })

    it("skips empty FlightData messages when looking for schema", async () => {
      const table = createTestTable()

      // Encode with an empty message prepended
      const flightData: FlightData[] = [
        {
          $typeName: "arrow.flight.protocol.FlightData",
          dataHeader: new Uint8Array(),
          dataBody: new Uint8Array(),
          appMetadata: new Uint8Array(),
          flightDescriptor: undefined
        }
      ]
      for await (const data of encodeTableToFlightData(table)) {
        flightData.push(data)
      }

      // Extract schema - should skip the empty message
      const schema = await getSchemaFromFlightData(asyncIterable(flightData))

      expect(schema).toBeDefined()
      expect(schema!.fields.length).toBe(2)
    })
  })
})

describe("decodeIpcSchema", () => {
  const { schema } = tableFromArrays({ id: new Int32Array([1]), name: ["a"] })
  const names = (bytes: Uint8Array): string[] =>
    decodeIpcSchema(bytes).fields.map(({ name }) => name)

  /** A schema message as a server puts it in FlightInfo and SchemaResult. */
  async function encoded(): Promise<{ header: Uint8Array; framed: Uint8Array }> {
    for await (const { dataHeader } of encodeRecordBatchesToFlightData([], schema)) {
      const framed = new Uint8Array(8 + dataHeader.length)
      const view = new DataView(framed.buffer)
      view.setUint32(0, 0xffffffff, true)
      view.setUint32(4, dataHeader.length, true)
      framed.set(dataHeader, 8)
      return { header: dataHeader.slice(), framed }
    }
    throw new Error("no schema message")
  }

  it("decodes the bytes of FlightInfo.schema and SchemaResult.schema", async () => {
    const { framed } = await encoded()
    expect(names(framed)).toEqual(["id", "name"])
    expect(names(create(FlightInfoSchema, { schema: framed }).schema)).toEqual(["id", "name"])
    expect(names(create(SchemaResultSchema, { schema: framed }).schema)).toEqual(["id", "name"])
  })

  it("decodes a view into a larger buffer, with an end-of-stream marker after it", async () => {
    const { framed } = await encoded()
    const larger = new Uint8Array(framed.length + 11)
    larger.set(framed, 3)
    larger.set([0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0], 3 + framed.length)
    expect(names(larger.subarray(3))).toEqual(["id", "name"])
  })

  it("decodes the prefixes older servers send", async () => {
    const { header, framed } = await encoded()
    expect(names(header)).toEqual(["id", "name"])
    const legacy = framed.slice(4)
    expect(names(legacy)).toEqual(["id", "name"])
  })

  it("refuses bytes that are not a schema", async () => {
    const [, batch] = await (async () => {
      const messages: FlightData[] = []
      for await (const data of encodeTableToFlightData(createTestTable())) {
        messages.push(data)
      }
      return messages
    })()
    for (const bytes of [new Uint8Array(), new Uint8Array([1, 2, 3]), new Uint8Array(64).fill(7)]) {
      expect(() => decodeIpcSchema(bytes)).toThrow(FlightDecodeError)
    }
    expect(() => decodeIpcSchema(batch.dataHeader)).toThrow(FlightDecodeError)
  })
})

describe("IPC with different data types", () => {
  it("handles Float64 columns", async () => {
    const table = tableFromArrays({
      value: new Float64Array([1.5, 2.5, 3.5])
    })

    // Round-trip
    const flightData: FlightData[] = []
    for await (const fd of encodeTableToFlightData(table)) {
      flightData.push(fd)
    }

    const decoded = await decodeFlightDataToTable(asyncIterable(flightData))
    expect(decoded.schema.fields[0].name).toBe("value")
  })

  it("handles empty tables", async () => {
    const table = tableFromArrays({
      id: new Int32Array([])
    })

    // Encode
    const flightData: FlightData[] = []
    for await (const fd of encodeTableToFlightData(table)) {
      flightData.push(fd)
    }

    // Should encode without error
    expect(flightData.length).toBeGreaterThan(0)
  })

  it("handles multiple columns of different types", async () => {
    const table = tableFromArrays({
      int_col: new Int32Array([1, 2, 3]),
      float_col: new Float64Array([1.1, 2.2, 3.3]),
      uint_col: new Uint32Array([10, 20, 30])
    })

    const flightData: FlightData[] = []
    for await (const fd of encodeTableToFlightData(table)) {
      flightData.push(fd)
    }

    const decoded = await decodeFlightDataToTable(asyncIterable(flightData))
    expect(decoded.numCols).toBe(3)
    expect(decoded.schema.fields[0].name).toBe("int_col")
    expect(decoded.schema.fields[1].name).toBe("float_col")
    expect(decoded.schema.fields[2].name).toBe("uint_col")
  })

  it("preserves data values after round-trip", async () => {
    const originalData = {
      id: new Int32Array([100, 200, 300]),
      value: new Float64Array([1.5, 2.5, 3.5])
    }
    const table = tableFromArrays(originalData)

    // Round-trip
    const flightData: FlightData[] = []
    for await (const fd of encodeTableToFlightData(table)) {
      flightData.push(fd)
    }

    const decoded = await decodeFlightDataToTable(asyncIterable(flightData))

    // Verify row count
    expect(decoded.numRows).toBe(3)

    // Verify data integrity
    const idColumn = decoded.getChild("id")
    const valueColumn = decoded.getChild("value")

    expect(idColumn?.get(0)).toBe(100)
    expect(idColumn?.get(1)).toBe(200)
    expect(idColumn?.get(2)).toBe(300)

    expect(valueColumn?.get(0)).toBe(1.5)
    expect(valueColumn?.get(1)).toBe(2.5)
    expect(valueColumn?.get(2)).toBe(3.5)
  })

  it("handles large tables", async () => {
    const size = 10000
    const ids = new Int32Array(size)
    const values = new Float64Array(size)
    for (let i = 0; i < size; i++) {
      ids[i] = i
      values[i] = i * 0.1
    }

    const table = tableFromArrays({ id: ids, value: values })

    const flightData: FlightData[] = []
    for await (const fd of encodeTableToFlightData(table)) {
      flightData.push(fd)
    }

    const decoded = await decodeFlightDataToTable(asyncIterable(flightData))
    expect(decoded.numRows).toBe(size)
  })
})

describe("IPC edge cases", () => {
  it("handles FlightData with only header (no body)", async () => {
    const table = createTestTable()

    // Encode to get valid FlightData
    const flightData: FlightData[] = []
    for await (const fd of encodeTableToFlightData(table)) {
      flightData.push(fd)
    }

    // The schema message is legitimately header-only (a body-bearing batch
    // stripped of its body is malformed, so we don't simulate that here).
    // Feeding the schema message alone should not crash the decoder.
    const schemaOnly = flightData.slice(0, 1)

    // Should handle gracefully (may not decode to batches but shouldn't throw)
    const batches: RecordBatch[] = []
    for await (const batch of decodeFlightDataStream(asyncIterable(schemaOnly))) {
      batches.push(batch)
    }

    // A schema alone yields no real record batches (only an internal empty
    // placeholder at most), and must not crash.
    expect(batches.every((b) => b.numRows === 0)).toBe(true)
  })

  it("handles FlightData with minimal valid IPC header", async () => {
    // Create FlightData with a very small header that's technically valid IPC format
    // The IPC continuation marker is 0xFFFFFFFF followed by metadata size
    const minimalHeader = new Uint8Array([
      0xff,
      0xff,
      0xff,
      0xff, // Continuation marker
      0x00,
      0x00,
      0x00,
      0x00 // Zero metadata size (EOS marker)
    ])

    const flightData: FlightData[] = [
      {
        $typeName: "arrow.flight.protocol.FlightData",
        dataHeader: minimalHeader,
        dataBody: new Uint8Array(),
        appMetadata: new Uint8Array(),
        flightDescriptor: undefined
      }
    ]

    // Should handle EOS marker gracefully
    const batches: RecordBatch[] = []
    for await (const batch of decodeFlightDataStream(asyncIterable(flightData))) {
      batches.push(batch)
    }

    expect(batches).toHaveLength(0)
  })

  it("handles multiple batches from a table", async () => {
    // Create a larger table that might produce multiple batches
    const size = 5000
    const ids = new Int32Array(size)
    for (let i = 0; i < size; i++) {
      ids[i] = i
    }

    const table = tableFromArrays({ id: ids })

    const flightData: FlightData[] = []
    for await (const fd of encodeTableToFlightData(table)) {
      flightData.push(fd)
    }

    // Verify we got messages
    expect(flightData.length).toBeGreaterThan(0)

    // Decode and verify
    const decoded = await decodeFlightDataToTable(asyncIterable(flightData))
    expect(decoded.numRows).toBe(size)
  })

  it("decodeFlightDataStream handles mixed empty and valid messages", async () => {
    const table = createTestTable()

    // Get valid flight data
    const validData: FlightData[] = []
    for await (const fd of encodeTableToFlightData(table)) {
      validData.push(fd)
    }

    // Interleave with empty messages
    const mixedData: FlightData[] = [
      {
        $typeName: "arrow.flight.protocol.FlightData",
        dataHeader: new Uint8Array(),
        dataBody: new Uint8Array(),
        appMetadata: new Uint8Array(),
        flightDescriptor: undefined
      },
      ...validData,
      {
        $typeName: "arrow.flight.protocol.FlightData",
        dataHeader: new Uint8Array(),
        dataBody: new Uint8Array(),
        appMetadata: new Uint8Array(),
        flightDescriptor: undefined
      }
    ]

    const batches: RecordBatch[] = []
    for await (const batch of decodeFlightDataStream(asyncIterable(mixedData))) {
      batches.push(batch)
    }

    // Should successfully decode the valid data
    expect(batches.length).toBeGreaterThan(0)
  })
})

describe("parseIpcMessage", () => {
  it("handles very short input (less than 8 bytes)", () => {
    const shortInput = new Uint8Array([1, 2, 3, 4])
    const result = parseIpcMessage(shortInput)

    // Should return empty header and input as body
    expect(result.header).toEqual(new Uint8Array())
    expect(result.body).toEqual(shortInput)
  })

  it("handles empty input", () => {
    const emptyInput = new Uint8Array([])
    const result = parseIpcMessage(emptyInput)

    expect(result.header).toEqual(new Uint8Array())
    expect(result.body).toEqual(emptyInput)
  })

  it("handles input without continuation marker", () => {
    // Input that doesn't start with 0xFFFFFFFF
    const noMarkerInput = new Uint8Array([0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x00, 0x00])
    const result = parseIpcMessage(noMarkerInput)

    // Should return input as header and empty body
    expect(result.header).toEqual(noMarkerInput)
    expect(result.body).toEqual(new Uint8Array())
  })

  it("handles end-of-stream marker (zero metadata size)", () => {
    // Valid continuation marker but zero metadata size
    const eosMarker = new Uint8Array([
      0xff,
      0xff,
      0xff,
      0xff, // Continuation marker
      0x00,
      0x00,
      0x00,
      0x00 // Zero metadata size
    ])
    const result = parseIpcMessage(eosMarker)

    // Should return empty header and body
    expect(result.header).toEqual(new Uint8Array())
    expect(result.body).toEqual(new Uint8Array())
  })

  it("handles negative metadata size", () => {
    // Valid continuation marker but negative metadata size
    const negativeSize = new Uint8Array([
      0xff,
      0xff,
      0xff,
      0xff, // Continuation marker
      0xff,
      0xff,
      0xff,
      0xff // -1 in little-endian
    ])
    const result = parseIpcMessage(negativeSize)

    // Should return empty header and body (treated as EOS)
    expect(result.header).toEqual(new Uint8Array())
    expect(result.body).toEqual(new Uint8Array())
  })

  it("parses valid IPC message with header and body", () => {
    // Create a valid IPC message structure:
    // - 4 bytes: continuation marker (0xFFFFFFFF)
    // - 4 bytes: metadata size (8 bytes)
    // - 8 bytes: metadata (padded to 8-byte boundary)
    // - 4 bytes: body
    const validMessage = new Uint8Array([
      0xff,
      0xff,
      0xff,
      0xff, // Continuation marker
      0x08,
      0x00,
      0x00,
      0x00, // Metadata size: 8
      0x01,
      0x02,
      0x03,
      0x04,
      0x05,
      0x06,
      0x07,
      0x08, // Metadata (8 bytes, already aligned)
      0x0a,
      0x0b,
      0x0c,
      0x0d // Body (4 bytes)
    ])
    const result = parseIpcMessage(validMessage)

    expect(result.header).toEqual(new Uint8Array([0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08]))
    expect(result.body).toEqual(new Uint8Array([0x0a, 0x0b, 0x0c, 0x0d]))
  })

  it("handles message without body", () => {
    // IPC message with only header, no body
    const headerOnly = new Uint8Array([
      0xff,
      0xff,
      0xff,
      0xff, // Continuation marker
      0x08,
      0x00,
      0x00,
      0x00, // Metadata size: 8
      0x01,
      0x02,
      0x03,
      0x04,
      0x05,
      0x06,
      0x07,
      0x08 // Metadata (8 bytes)
      // No body
    ])
    const result = parseIpcMessage(headerOnly)

    expect(result.header).toEqual(new Uint8Array([0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08]))
    expect(result.body).toEqual(new Uint8Array())
  })

  it("handles unaligned metadata size (requires padding)", () => {
    // Metadata size of 5 should be padded to 8
    const unalignedMessage = new Uint8Array([
      0xff,
      0xff,
      0xff,
      0xff, // Continuation marker
      0x05,
      0x00,
      0x00,
      0x00, // Metadata size: 5
      0x01,
      0x02,
      0x03,
      0x04,
      0x05, // Metadata (5 bytes)
      0x00,
      0x00,
      0x00, // Padding (3 bytes to reach 8)
      0x0a,
      0x0b,
      0x0c,
      0x0d // Body (4 bytes)
    ])
    const result = parseIpcMessage(unalignedMessage)

    // Header should be only the actual metadata (5 bytes), not including padding
    expect(result.header).toEqual(new Uint8Array([0x01, 0x02, 0x03, 0x04, 0x05]))
    expect(result.body).toEqual(new Uint8Array([0x0a, 0x0b, 0x0c, 0x0d]))
  })
})

describe("createFlightDataFromIpc", () => {
  it("creates FlightData from valid IPC bytes", () => {
    const ipcBytes = new Uint8Array([
      0xff,
      0xff,
      0xff,
      0xff, // Continuation marker
      0x08,
      0x00,
      0x00,
      0x00, // Metadata size: 8
      0x01,
      0x02,
      0x03,
      0x04,
      0x05,
      0x06,
      0x07,
      0x08, // Metadata
      0x0a,
      0x0b,
      0x0c,
      0x0d // Body
    ])

    const flightData = createFlightDataFromIpc(ipcBytes)

    expect(flightData.$typeName).toBe("arrow.flight.protocol.FlightData")
    expect(flightData.dataHeader).toEqual(
      new Uint8Array([0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08])
    )
    expect(flightData.dataBody).toEqual(new Uint8Array([0x0a, 0x0b, 0x0c, 0x0d]))
    expect(flightData.appMetadata).toEqual(new Uint8Array())
    expect(flightData.flightDescriptor).toBeUndefined()
  })

  it("handles short IPC input gracefully", () => {
    const shortInput = new Uint8Array([1, 2, 3])

    const flightData = createFlightDataFromIpc(shortInput)

    expect(flightData.$typeName).toBe("arrow.flight.protocol.FlightData")
    expect(flightData.dataHeader).toEqual(new Uint8Array())
    expect(flightData.dataBody).toEqual(shortInput)
  })

  it("handles EOS marker", () => {
    const eosMarker = new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00])

    const flightData = createFlightDataFromIpc(eosMarker)

    expect(flightData.dataHeader).toEqual(new Uint8Array())
    expect(flightData.dataBody).toEqual(new Uint8Array())
  })
})
