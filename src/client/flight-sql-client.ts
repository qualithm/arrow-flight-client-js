import {
  create,
  type DescMessage,
  fromBinary,
  type MessageShape,
  toBinary
} from "@bufbuild/protobuf"
import { type Any, anyPack, AnySchema, anyUnpack } from "@bufbuild/protobuf/wkt"
import type { RecordBatch, Schema, Table, TypeMap } from "apache-arrow"

import type { FlightData, FlightInfo } from "../gen/arrow/flight/Flight_pb.js"
import {
  ActionBeginTransactionRequestSchema,
  type ActionBeginTransactionResult,
  ActionBeginTransactionResultSchema,
  ActionClosePreparedStatementRequestSchema,
  ActionCreatePreparedStatementRequestSchema,
  type ActionCreatePreparedStatementResult,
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
  DoPutPreparedStatementResultSchema,
  DoPutUpdateResultSchema
} from "../gen/arrow/flight/FlightSql_pb.js"
import { withDescriptor } from "./descriptor.js"
import { FlightDecodeError, FlightError } from "./errors.js"
import { FlightClient } from "./flight-client.js"
import {
  checkBatchSchemas,
  decodeFlightDataStream,
  decodeIpcSchema,
  type EncodeFlightDataOptions,
  encodeRecordBatchesToFlightData,
  tableFromBatches,
  widenSchema,
  withSchema
} from "./ipc.js"
import { parameterBinder } from "./parameters.js"
import type { CallOptions, FlightClientOptions } from "./types.js"

/**
 * Flight SQL action type identifiers.
 */
const FLIGHT_SQL_ACTIONS = {
  CREATE_PREPARED_STATEMENT: "CreatePreparedStatement",
  CLOSE_PREPARED_STATEMENT: "ClosePreparedStatement",
  BEGIN_TRANSACTION: "BeginTransaction",
  END_TRANSACTION: "EndTransaction"
} as const

/**
 * Encodes a Flight SQL command or action request as a protobuf Any, the envelope the server
 * dispatches on.
 *
 * @param schema - The message's schema
 * @param message - The message to wrap
 * @returns The encoded Any
 */
function packMessage<Desc extends DescMessage>(
  schema: Desc,
  message: MessageShape<Desc>
): Uint8Array {
  return toBinary(AnySchema, anyPack(schema, message))
}

/**
 * Decodes a server's result: a protobuf Any holding the expected message, or,
 * from a server that skips the Any, that message itself. A body that parses as
 * an Any with a type URL (one containing `/`) must name the expected message.
 *
 * @param schema - The message the result must hold
 * @param body - The encoded result
 * @returns The decoded message
 * @throws {FlightDecodeError} When the body decodes as neither, or its Any holds another message type
 */
function unpackMessage<Desc extends DescMessage>(
  schema: Desc,
  body: Uint8Array
): MessageShape<Desc> {
  let any: Any | undefined
  try {
    any = fromBinary(AnySchema, body)
  } catch {
    any = undefined
  }
  if (any?.typeUrl.includes("/") === true) {
    let message: MessageShape<Desc> | undefined
    try {
      message = anyUnpack(any, schema)
    } catch (error) {
      throw new FlightDecodeError(`failed to decode ${schema.typeName} result`, error)
    }
    if (message === undefined) {
      throw new FlightDecodeError(`expected a ${schema.typeName} result, got "${any.typeUrl}"`)
    }
    return message
  }
  try {
    return fromBinary(schema, body)
  } catch (error) {
    throw new FlightDecodeError(`failed to decode ${schema.typeName} result`, error)
  }
}

/**
 * Reads only the first of `batches`, for its schema.
 *
 * @param batches - The batches a caller passed
 * @returns That schema and an iterable of every batch, or undefined if there are none
 * @throws {FlightError} When `batches` is an array and one does not match the first
 */
async function peekBatches(
  batches: AsyncIterable<RecordBatch> | Iterable<RecordBatch>
): Promise<
  { schema: Schema; all: AsyncIterable<RecordBatch> | Iterable<RecordBatch> } | undefined
> {
  if (Array.isArray(batches)) {
    const array = batches as RecordBatch[]
    if (array.length === 0) {
      return undefined
    }
    const { schema } = array[0]
    // Refused here, before the DoPut opens, so the server never sees part of them
    checkBatchSchemas(array, schema)
    return { schema, all: array }
  }

  async function* each(): AsyncGenerator<RecordBatch> {
    yield* batches
  }
  const source = each()
  const first = await source.next()
  if (first.done === true) {
    return undefined
  }
  async function* all(): AsyncGenerator<RecordBatch> {
    try {
      yield first.value as RecordBatch
      yield* source
    } finally {
      await source.return(undefined)
    }
  }
  return { schema: first.value.schema, all: all() }
}

/** The encoded command that runs a prepared query, or binds its parameters. */
function preparedQuery(handle: Uint8Array): Uint8Array {
  const command = create(CommandPreparedStatementQuerySchema, { preparedStatementHandle: handle })
  return packMessage(CommandPreparedStatementQuerySchema, command)
}

/**
 * Encodes parameter batches under the schema the statement declares for them.
 *
 * @returns The FlightData messages, or undefined if there are no batches
 */
async function encodeParameters(
  { parameterSchema }: PreparedStatement,
  parameters: AsyncIterable<RecordBatch> | Iterable<RecordBatch> | undefined,
  options: EncodeFlightDataOptions | undefined
): Promise<AsyncIterable<FlightData> | undefined> {
  if (parameters === undefined) {
    return undefined
  }
  const bind = parameterBinder(parameterSchema)
  async function* each(): AsyncGenerator<RecordBatch> {
    let index = 0
    for await (const batch of parameters ?? []) {
      yield bind(batch, index++)
    }
  }
  // An array is converted whole, so a bad batch is refused before any is sent
  const batches = await peekBatches(
    Array.isArray(parameters) ? (parameters as RecordBatch[]).map(bind) : each()
  )
  return batches && encodeRecordBatchesToFlightData(batches.all, batches.schema, options)
}

/**
 * The schema a FlightInfo carries, if it carries one this client can decode.
 * One it can't is no reason to refuse rows that do decode, so it counts as none.
 */
function infoSchema({ schema }: FlightInfo): Schema | undefined {
  try {
    return schema.length === 0 ? undefined : decodeIpcSchema(schema)
  } catch {
    return undefined
  }
}

/**
 * Options for executing a SQL query.
 */
export type ExecuteQueryOptions = {
  /**
   * Execute the query within this transaction.
   * If not provided, the query is auto-committed.
   */
  transactionId?: Uint8Array

  /**
   * Cancels the query, including a result transfer already under way, when
   * aborted. The query rejects with a `FlightCancelledError`. Pass
   * `AbortSignal.timeout(ms)` to bound the whole query, since only its
   * `GetFlightInfo` call has a default deadline.
   */
  signal?: AbortSignal
}

/**
 * Options every catalog read takes.
 */
export type CatalogReadOptions = {
  /**
   * Cancels this read alone, including a result transfer already under way,
   * when aborted. The read rejects with a `FlightCancelledError`. Pass
   * `AbortSignal.timeout(ms)` to bound the whole read, since only its
   * `GetFlightInfo` call has a default deadline.
   */
  signal?: AbortSignal
}

/**
 * Options for executing a SQL update (INSERT, UPDATE, DELETE).
 */
export type ExecuteUpdateOptions = {
  /**
   * Execute the update within this transaction.
   * If not provided, the update is auto-committed.
   */
  transactionId?: Uint8Array
}

/**
 * Result of executing a SQL update.
 */
export type UpdateResult = {
  /**
   * Number of records affected by the update.
   * -1 indicates an unknown count: the server sent no result, or said so.
   */
  recordCount: bigint
}

/**
 * Prepared statement handle returned from preparing a SQL statement.
 */
export type PreparedStatement = {
  /**
   * Opaque handle for the prepared statement on the server. Binding query
   * parameters replaces it when the server answers with a new one.
   */
  handle: Uint8Array

  /**
   * Schema of the result set (IPC-encoded).
   * Empty if the statement doesn't return results.
   */
  datasetSchema: Uint8Array

  /**
   * Schema of the parameters (IPC-encoded).
   * Empty if the statement has no parameters.
   */
  parameterSchema: Uint8Array

  /**
   * The server's hint for how to execute the statement: `true` for
   * `executePreparedUpdate`, `false` for `executePrepared`. `undefined` when the
   * server gives no hint.
   */
  isUpdate?: boolean
}

/**
 * Transaction handle returned from beginning a transaction.
 */
export type Transaction = {
  /**
   * Opaque handle for the transaction on the server.
   */
  id: Uint8Array
}

/**
 * Arrow Flight SQL client for executing SQL queries and managing transactions.
 *
 * FlightSqlClient wraps FlightClient using composition, providing Flight SQL
 * specific operations while delegating core Flight RPC to the underlying client.
 *
 * @example
 * ```ts
 * const client = new FlightSqlClient({ url: "https://flight.example.com:8815" })
 *
 * // Execute a query and get results as a Table
 * const table = await client.query("SELECT * FROM users")
 * console.log(`Got ${table.numRows} rows`)
 *
 * // Execute an update
 * const result = await client.executeUpdate("INSERT INTO users (name) VALUES ('Alice')")
 * console.log(`Inserted ${result.recordCount} rows`)
 *
 * // Use prepared statements
 * const stmt = await client.prepare("SELECT * FROM users WHERE id = ?")
 * const rows = await client.executePrepared(stmt, tableFromArrays({ id: [42] }).batches)
 * await client.closePreparedStatement(stmt)
 *
 * client.close()
 * ```
 */
export class FlightSqlClient implements AsyncDisposable {
  readonly #flight: FlightClient

  /**
   * Creates a new FlightSqlClient.
   *
   * @param optionsOrClient - Either FlightClientOptions to create a new FlightClient,
   *                          or an existing FlightClient instance to wrap.
   */
  constructor(optionsOrClient: FlightClientOptions | FlightClient) {
    // Duck-type check: FlightClient has getFlightInfo method, options don't
    if (
      typeof (optionsOrClient as FlightClient).getFlightInfo === "function" &&
      typeof (optionsOrClient as FlightClient).doGet === "function"
    ) {
      this.#flight = optionsOrClient as FlightClient
    } else {
      this.#flight = new FlightClient(optionsOrClient)
    }
  }

  /**
   * The underlying Flight client.
   * Use this for advanced Flight operations not covered by Flight SQL.
   */
  get flight(): FlightClient {
    return this.#flight
  }

  /**
   * The base URL of the Flight server.
   */
  get url(): string {
    return this.#flight.url
  }

  /**
   * Whether the client has been closed.
   */
  get closed(): boolean {
    return this.#flight.closed
  }

  /**
   * Close the client for good, and the Flight client it wraps: cancel every
   * call in flight and close the connection. Pending queries reject with a
   * `FlightCancelledError`. To cancel one query, pass a `signal` in its options.
   */
  close(): void {
    this.#flight.close()
  }

  /** Closes the client when an `await using` scope ends. */
  async [Symbol.asyncDispose](): Promise<void> {
    await this.#flight[Symbol.asyncDispose]()
  }

  /**
   * Authenticate with the server using configured credentials.
   */
  async authenticate(): Promise<string | undefined> {
    return this.#flight.authenticate()
  }

  // ── SQL Query Execution ─────────────────────────────────────────────

  /**
   * Execute a SQL query and return results as an Arrow Table.
   *
   * This is a convenience method that combines getFlightInfo and doGet
   * to fetch all query results into memory. A query with no rows returns an
   * empty Table with the result's columns.
   *
   * @param query - SQL query string
   * @param options - Query execution options
   * @returns Arrow Table containing query results
   *
   * @example
   * ```ts
   * const table = await client.query("SELECT * FROM users WHERE active = true")
   * console.log(`Found ${table.numRows} active users`)
   * ```
   */
  async query<T extends TypeMap = TypeMap>(
    query: string,
    options?: ExecuteQueryOptions
  ): Promise<Table<T>> {
    const call = { signal: options?.signal }
    const flightInfo = await this.getQueryInfo(query, options)
    return this.#readTable<T>(flightInfo, call)
  }

  /**
   * Execute a SQL query and return results as a stream of RecordBatches.
   *
   * Use this for large result sets to avoid loading all data into memory: each
   * batch is yielded as it arrives, and the next is read only when asked for.
   *
   * @param query - SQL query string
   * @param options - Query execution options
   * @yields RecordBatch objects
   * @throws {FlightDecodeError} When an endpoint's schema differs from the result's in a field name or type
   *
   * @example
   * ```ts
   * for await (const batch of client.queryBatches("SELECT * FROM large_table")) {
   *   processBatch(batch)
   * }
   * ```
   */
  async *queryBatches<T extends TypeMap = TypeMap>(
    query: string,
    options?: ExecuteQueryOptions
  ): AsyncGenerator<RecordBatch<T>> {
    const flightInfo = await this.getQueryInfo(query, options)
    yield* this.#readBatches<T>(flightInfo, { signal: options?.signal })
  }

  /**
   * Execute a SQL query and return the raw FlightData stream.
   *
   * This is the lowest-level query method, useful when you need
   * access to raw Flight data or custom decoding.
   *
   * @param query - SQL query string
   * @param options - Query execution options
   * @yields FlightData messages
   */
  async *queryStream(query: string, options?: ExecuteQueryOptions): AsyncGenerator<FlightData> {
    const flightInfo = await this.getQueryInfo(query, options)
    yield* this.#readEndpoints(flightInfo, { signal: options?.signal })
  }

  /**
   * Get FlightInfo for a SQL query without executing it.
   *
   * Use this to inspect the query plan, schema, or endpoints
   * before fetching data.
   *
   * @param query - SQL query string
   * @param options - Query execution options
   * @returns FlightInfo describing the query results
   */
  async getQueryInfo(query: string, options?: ExecuteQueryOptions): Promise<FlightInfo> {
    const command = create(CommandStatementQuerySchema, {
      query,
      transactionId: options?.transactionId
    })
    const cmdBytes = packMessage(CommandStatementQuerySchema, command)
    return this.#flight.getFlightInfo({ type: "cmd", cmd: cmdBytes }, { signal: options?.signal })
  }

  // ── SQL Update Execution ────────────────────────────────────────────

  /**
   * Execute a SQL update statement (INSERT, UPDATE, DELETE, DDL).
   *
   * @param query - SQL update statement
   * @param options - Update execution options
   * @returns Update result with affected row count
   *
   * @example
   * ```ts
   * const result = await client.executeUpdate("DELETE FROM users WHERE inactive = true")
   * console.log(`Deleted ${result.recordCount} inactive users`)
   * ```
   */
  async executeUpdate(query: string, options?: ExecuteUpdateOptions): Promise<UpdateResult> {
    // Create CommandStatementUpdate
    const command = create(CommandStatementUpdateSchema, {
      query,
      transactionId: options?.transactionId
    })

    const cmdBytes = packMessage(CommandStatementUpdateSchema, command)

    return this.#putUpdate(withDescriptor([], { type: "cmd", cmd: cmdBytes }))
  }

  // ── Prepared Statements ─────────────────────────────────────────────

  /**
   * Prepare a SQL statement for repeated execution.
   *
   * @param query - SQL query with optional parameter placeholders
   * @param transactionId - Optional transaction to associate with the statement
   * @returns Prepared statement handle
   *
   * @example
   * ```ts
   * const stmt = await client.prepare("SELECT * FROM users WHERE id = ?")
   * const rows = await client.executePrepared(stmt, tableFromArrays({ id: [42] }).batches)
   * await client.closePreparedStatement(stmt)
   * ```
   */
  async prepare(query: string, transactionId?: Uint8Array): Promise<PreparedStatement> {
    const request = create(ActionCreatePreparedStatementRequestSchema, {
      query,
      transactionId
    })

    const requestBytes = packMessage(ActionCreatePreparedStatementRequestSchema, request)

    let result: ActionCreatePreparedStatementResult | undefined
    for await (const response of this.#flight.doAction({
      type: FLIGHT_SQL_ACTIONS.CREATE_PREPARED_STATEMENT,
      body: requestBytes
    })) {
      // Read to the end: leaving early would cancel the action
      result ??= unpackMessage(ActionCreatePreparedStatementResultSchema, response.body)
    }

    if (!result) {
      throw new FlightError("failed to create prepared statement: no response from server")
    }

    const statement: PreparedStatement = {
      handle: result.preparedStatementHandle,
      datasetSchema: result.datasetSchema,
      parameterSchema: result.parameterSchema
    }
    if (result.isUpdate !== undefined) {
      statement.isUpdate = result.isUpdate
    }
    return statement
  }

  /**
   * Execute a prepared query statement and return results as a Table.
   *
   * @param statement - Prepared statement from prepare(). Its handle is
   * replaced if the server answers the parameters with a new one. The protocol
   * lets that retire the old handle, so give queries that run at the same time
   * a statement each
   * @param parameters - Parameter values as RecordBatches, one column for each
   * placeholder, in order. Column names don't matter, and numbers and
   * dictionary-encoded strings are converted to the types the server declares.
   * Without any, the statement runs with the parameters last bound to it
   * @param options - Size cap for each parameter FlightData message
   * @returns Arrow Table containing query results
   * @throws {FlightError} If a batch does not have one column for each
   * parameter, or a number does not fit its parameter's integer type
   *
   * @example
   * ```ts
   * import { tableFromArrays } from "apache-arrow"
   *
   * const stmt = await client.prepare("SELECT * FROM users WHERE id = ?")
   * const table = await client.executePrepared(stmt, tableFromArrays({ id: [42] }).batches)
   * ```
   */
  async executePrepared<T extends TypeMap = TypeMap>(
    statement: PreparedStatement,
    parameters?: AsyncIterable<RecordBatch> | Iterable<RecordBatch>,
    options?: EncodeFlightDataOptions
  ): Promise<Table<T>> {
    const handle = await this.#bindParameters(statement, parameters, options)
    return this.#readTable<T>(await this.#getPreparedInfo(handle))
  }

  /**
   * Execute a prepared query statement and return results as a stream.
   *
   * @param statement - Prepared statement from prepare()
   * @param parameters - Parameter values, as for `executePrepared`
   * @param options - Size cap for each parameter FlightData message
   * @yields FlightData messages
   * @throws {FlightError} As `executePrepared` does
   */
  async *executePreparedStream(
    statement: PreparedStatement,
    parameters?: AsyncIterable<RecordBatch> | Iterable<RecordBatch>,
    options?: EncodeFlightDataOptions
  ): AsyncGenerator<FlightData> {
    const handle = await this.#bindParameters(statement, parameters, options)
    yield* this.#readEndpoints(await this.#getPreparedInfo(handle))
  }

  /**
   * Execute a prepared update statement and return affected row count.
   *
   * @param statement - Prepared statement from prepare()
   * @param parameters - Optional parameter values as RecordBatches, sent as
   * they are read and converted as for `executePrepared`
   * @param options - Size cap for each parameter FlightData message
   * @returns Update result with affected row count
   * @throws {FlightError} If a batch does not have one column for each
   * parameter, a number does not fit its parameter's integer type, a batch's
   * schema differs from the first one's, `maxFlightDataBytes` is not a positive
   * integer, or one parameter row alone encodes to a message over it
   */
  async executePreparedUpdate(
    statement: PreparedStatement,
    parameters?: AsyncIterable<RecordBatch> | Iterable<RecordBatch>,
    options?: EncodeFlightDataOptions
  ): Promise<UpdateResult> {
    const command = create(CommandPreparedStatementUpdateSchema, {
      preparedStatementHandle: statement.handle
    })

    const cmdBytes = packMessage(CommandPreparedStatementUpdateSchema, command)

    const encoded = await encodeParameters(statement, parameters, options)
    return this.#putUpdate(withDescriptor(encoded ?? [], { type: "cmd", cmd: cmdBytes }))
  }

  /**
   * Close a prepared statement and release server resources.
   *
   * @param statement - Prepared statement to close
   */
  async closePreparedStatement(statement: PreparedStatement): Promise<void> {
    const request = create(ActionClosePreparedStatementRequestSchema, {
      preparedStatementHandle: statement.handle
    })

    const requestBytes = packMessage(ActionClosePreparedStatementRequestSchema, request)

    // Fire and forget - no response expected
    for await (const _ of this.#flight.doAction({
      type: FLIGHT_SQL_ACTIONS.CLOSE_PREPARED_STATEMENT,
      body: requestBytes
    })) {
      // Consume stream
    }
  }

  // ── Transactions ────────────────────────────────────────────────────

  /**
   * Begin a new transaction.
   *
   * @returns Transaction handle
   *
   * @example
   * ```ts
   * const txn = await client.beginTransaction()
   * try {
   *   await client.executeUpdate("INSERT INTO users ...", { transactionId: txn.id })
   *   await client.executeUpdate("INSERT INTO logs ...", { transactionId: txn.id })
   *   await client.commit(txn)
   * } catch (e) {
   *   await client.rollback(txn)
   *   throw e
   * }
   * ```
   */
  async beginTransaction(): Promise<Transaction> {
    const request = create(ActionBeginTransactionRequestSchema, {})
    const requestBytes = packMessage(ActionBeginTransactionRequestSchema, request)

    let result: ActionBeginTransactionResult | undefined
    for await (const response of this.#flight.doAction({
      type: FLIGHT_SQL_ACTIONS.BEGIN_TRANSACTION,
      body: requestBytes
    })) {
      // Read to the end: leaving early would cancel the action
      result ??= unpackMessage(ActionBeginTransactionResultSchema, response.body)
    }

    if (!result) {
      throw new FlightError("failed to begin transaction: no response from server")
    }

    return {
      id: result.transactionId
    }
  }

  /**
   * Commit a transaction.
   *
   * @param transaction - Transaction to commit
   */
  async commit(transaction: Transaction): Promise<void> {
    await this.#endTransaction(transaction, ActionEndTransactionRequest_EndTransaction.COMMIT)
  }

  /**
   * Roll back a transaction.
   *
   * @param transaction - Transaction to roll back
   */
  async rollback(transaction: Transaction): Promise<void> {
    await this.#endTransaction(transaction, ActionEndTransactionRequest_EndTransaction.ROLLBACK)
  }

  // ── Database Metadata ───────────────────────────────────────────────

  /**
   * Get the list of catalogs in the database.
   *
   * @param options - A signal to cancel the read
   * @returns Arrow Table with catalog_name column
   *
   * @example
   * ```ts
   * const catalogs = await client.getCatalogs()
   * for (const row of catalogs) {
   *   console.log(row.catalog_name)
   * }
   * ```
   */
  async getCatalogs<T extends TypeMap = TypeMap>(options?: CatalogReadOptions): Promise<Table<T>> {
    const command = create(CommandGetCatalogsSchema, {})
    const cmdBytes = packMessage(CommandGetCatalogsSchema, command)
    return this.#executeMetadataQuery<T>(cmdBytes, options)
  }

  /**
   * Get the list of database schemas.
   *
   * @param options - Filter options, and a signal to cancel the read
   * @returns Arrow Table with catalog_name and db_schema_name columns
   *
   * @example
   * ```ts
   * const schemas = await client.getDbSchemas({ catalog: "my_catalog" })
   * ```
   */
  async getDbSchemas<T extends TypeMap = TypeMap>(
    options?: CatalogReadOptions & {
      /** Filter by catalog name */
      catalog?: string
      /** Filter pattern for schema names (supports % and _ wildcards) */
      dbSchemaFilterPattern?: string
    }
  ): Promise<Table<T>> {
    const command = create(CommandGetDbSchemasSchema, {
      catalog: options?.catalog,
      dbSchemaFilterPattern: options?.dbSchemaFilterPattern
    })
    const cmdBytes = packMessage(CommandGetDbSchemasSchema, command)
    return this.#executeMetadataQuery<T>(cmdBytes, options)
  }

  /**
   * Get the list of tables.
   *
   * @param options - Filter options, and a signal to cancel the read
   * @returns Arrow Table with catalog_name, db_schema_name, table_name, table_type columns
   *
   * @example
   * ```ts
   * const tables = await client.getTables({ tableTypes: ["TABLE", "VIEW"] })
   * ```
   */
  async getTables<T extends TypeMap = TypeMap>(
    options?: CatalogReadOptions & {
      /** Filter by catalog name */
      catalog?: string
      /** Filter pattern for schema names (supports % and _ wildcards) */
      dbSchemaFilterPattern?: string
      /** Filter pattern for table names (supports % and _ wildcards) */
      tableNameFilterPattern?: string
      /** Filter by table types (e.g., "TABLE", "VIEW") */
      tableTypes?: string[]
      /** Include table schema in results */
      includeSchema?: boolean
    }
  ): Promise<Table<T>> {
    const command = create(CommandGetTablesSchema, {
      catalog: options?.catalog,
      dbSchemaFilterPattern: options?.dbSchemaFilterPattern,
      tableNameFilterPattern: options?.tableNameFilterPattern,
      tableTypes: options?.tableTypes ?? [],
      includeSchema: options?.includeSchema ?? false
    })
    const cmdBytes = packMessage(CommandGetTablesSchema, command)
    return this.#executeMetadataQuery<T>(cmdBytes, options)
  }

  /**
   * Get the list of table types supported by the server.
   *
   * @param options - A signal to cancel the read
   * @returns Arrow Table with table_type column
   *
   * @example
   * ```ts
   * const tableTypes = await client.getTableTypes()
   * // Common types: TABLE, VIEW, SYSTEM TABLE
   * ```
   */
  async getTableTypes<T extends TypeMap = TypeMap>(
    options?: CatalogReadOptions
  ): Promise<Table<T>> {
    const command = create(CommandGetTableTypesSchema, {})
    const cmdBytes = packMessage(CommandGetTableTypesSchema, command)
    return this.#executeMetadataQuery<T>(cmdBytes, options)
  }

  /**
   * Get the primary keys for a table.
   *
   * @param table - Table name (required)
   * @param options - Additional filter options, and a signal to cancel the read
   * @returns Arrow Table with catalog_name, db_schema_name, table_name, column_name, key_name, key_sequence columns
   *
   * @example
   * ```ts
   * const keys = await client.getPrimaryKeys("users", { catalog: "my_db" })
   * ```
   */
  async getPrimaryKeys<T extends TypeMap = TypeMap>(
    table: string,
    options?: CatalogReadOptions & {
      /** Catalog containing the table */
      catalog?: string
      /** Schema containing the table */
      dbSchema?: string
    }
  ): Promise<Table<T>> {
    const command = create(CommandGetPrimaryKeysSchema, {
      table,
      catalog: options?.catalog,
      dbSchema: options?.dbSchema
    })
    const cmdBytes = packMessage(CommandGetPrimaryKeysSchema, command)
    return this.#executeMetadataQuery<T>(cmdBytes, options)
  }

  // ── Private Helpers ─────────────────────────────────────────────────

  /**
   * Execute a metadata query and return the results as a Table.
   */
  async #executeMetadataQuery<T extends TypeMap = TypeMap>(
    cmdBytes: Uint8Array,
    options: CatalogReadOptions | undefined
  ): Promise<Table<T>> {
    const call = { signal: options?.signal }
    const flightInfo = await this.#flight.getFlightInfo({ type: "cmd", cmd: cmdBytes }, call)
    return this.#readTable<T>(flightInfo, call)
  }

  /**
   * Binds a prepared query's parameters, if there are any.
   *
   * @returns The handle to run the query with. The statement keeps it too, but
   * another execution may have replaced that one by the time this query runs
   */
  async #bindParameters(
    statement: PreparedStatement,
    parameters: AsyncIterable<RecordBatch> | Iterable<RecordBatch> | undefined,
    options: EncodeFlightDataOptions | undefined
  ): Promise<Uint8Array> {
    let { handle } = statement
    const encoded = await encodeParameters(statement, parameters, options)
    if (encoded === undefined) {
      return handle
    }
    const cmd = preparedQuery(handle)
    for await (const { appMetadata } of this.#flight.doPut(
      withDescriptor(encoded, { type: "cmd", cmd })
    )) {
      // Servers that predate the result, or keep the handle, send none
      const { preparedStatementHandle } = fromBinary(
        DoPutPreparedStatementResultSchema,
        appMetadata
      )
      handle = preparedStatementHandle ?? handle
    }
    statement.handle = handle
    return handle
  }

  /** Gets the FlightInfo of a prepared query. */
  async #getPreparedInfo(handle: Uint8Array): Promise<FlightInfo> {
    return this.#flight.getFlightInfo({ type: "cmd", cmd: preparedQuery(handle) })
  }

  /** Reads every endpoint of a FlightInfo, one after another. */
  async *#readEndpoints(flightInfo: FlightInfo, call?: CallOptions): AsyncGenerator<FlightData> {
    for (const endpoint of flightInfo.endpoint) {
      yield* this.#flight.fetchEndpoint(endpoint, call)
    }
  }

  /**
   * Reads a FlightInfo's whole result. Its schema stands in for a result with
   * no endpoints or no messages, which the protocol allows for an empty one.
   */
  async #readTable<T extends TypeMap>(
    flightInfo: FlightInfo,
    call?: CallOptions
  ): Promise<Table<T>> {
    return tableFromBatches<T>(this.#readBatches<T>(flightInfo, call), infoSchema(flightInfo))
  }

  /**
   * Decodes each endpoint of a FlightInfo as its own stream. Endpoints that
   * differ only in nullability yield their batches with each such field
   * nullable from then on; any other difference is refused.
   *
   * @throws {FlightDecodeError} Naming the first endpoint whose schema differs
   */
  async *#readBatches<T extends TypeMap>(
    flightInfo: FlightInfo,
    call?: CallOptions
  ): AsyncGenerator<RecordBatch<T>> {
    let widest: Schema | undefined
    for (const [index, endpoint] of flightInfo.endpoint.entries()) {
      for await (const batch of decodeFlightDataStream<T>(
        this.#flight.fetchEndpoint(endpoint, call)
      )) {
        if (widest === undefined) {
          widest = batch.schema
        } else if (batch.schema !== widest) {
          const widened = widenSchema(widest, batch.schema)
          if (widened === undefined) {
            throw new FlightDecodeError(
              `endpoint ${String(index)} has a schema that differs from the result's in a field name or type`
            )
          }
          widest = widened
        }
        yield withSchema(batch, widest)
      }
    }
  }

  /** Commits or rolls back a transaction using EndTransaction action. */
  async #endTransaction(
    transaction: Transaction,
    action: ActionEndTransactionRequest_EndTransaction
  ): Promise<void> {
    const request = create(ActionEndTransactionRequestSchema, {
      transactionId: transaction.id,
      action
    })

    const requestBytes = packMessage(ActionEndTransactionRequestSchema, request)

    for await (const _ of this.#flight.doAction({
      type: FLIGHT_SQL_ACTIONS.END_TRANSACTION,
      body: requestBytes
    })) {
      // Consume stream
    }
  }

  /** Runs an update's DoPut and reads the affected row count from its result. */
  async #putUpdate(data: AsyncIterable<FlightData>): Promise<UpdateResult> {
    let recordCount = -1n
    for await (const { appMetadata } of this.#flight.doPut(data)) {
      // No bytes at all is how protobuf encodes a count of 0
      ;({ recordCount } = fromBinary(DoPutUpdateResultSchema, appMetadata))
    }
    return { recordCount }
  }
}
