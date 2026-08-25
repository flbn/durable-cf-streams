import { Deferred, Effect } from "effect";
import {
  CONVERSATION_MAX_BATCH_STRING_LENGTH,
  CONVERSATION_MAX_ENCODED_BATCH_BYTES,
} from "../conversation-store-limits.js";
import { calculateCursor } from "../cursor.js";
import {
  InvalidOffsetError,
  InvalidProducerError,
  PayloadTooLargeError,
  StreamClosedError,
  StreamConflictError,
  StreamNotFoundError,
} from "../errors.js";
import {
  formatOffset,
  initialOffset,
  offsetToBytePos,
  parseOffset,
} from "../offsets.js";
import {
  evaluateClaimedProducerAppend,
  evaluateProducerAppend,
  type ProducerAppendDecision,
} from "../producer.js";
import {
  formatJsonResponse,
  generateETag,
  isExpired,
  isJsonContentType,
  processJsonAppend,
} from "../protocol.js";
import type {
  FoldCheckpoint,
  GetFoldCheckpointOptions,
  Offset,
  ProducerClaim,
  ProducerState,
  SqlAppendOptions,
  SqlAppendResult,
  SqlGetOptions,
  SqlGetResult,
  SqlHeadResult,
  SqlPutOptions,
  SqlPutResult,
  SqlWaitOptions,
  SqlWaitResult,
  StreamAppendBatch,
  StreamIncarnation,
  StreamMessage,
  StreamStorageState,
} from "../types.js";
import {
  createFoldCheckpointSql,
  FOLD_CHECKPOINT_CHUNK_LENGTH,
  FOLD_CHECKPOINT_CHUNKS_SELECT_SQL,
  FOLD_CHECKPOINT_SELECT_SQL,
  type FoldCheckpointChunkRow,
  type FoldCheckpointRow,
  isFoldCheckpointAtOrBefore,
  materializeFoldCheckpoint,
  prepareFoldCheckpointWrite,
  resolveFoldCheckpointStringLength,
} from "./fold-checkpoints.js";
import type { SqlStreamStore } from "./interface.js";
import { rethrowSqlPayloadTooLargeError } from "./platform-errors.js";
import {
  readSqlAppendBatches,
  readSqlChunkMessages,
  type SqlChunkMessagesResult,
  type SqlChunkRow,
  sqlAppendChunksEqual,
} from "./sql-chunks.js";
import {
  appendResultWithOffset,
  assertAppendPreconditionSubmission,
  assertProducerRetryReceiptMatches,
  assertStreamIncarnation,
  assertStrictSqlAppend,
  assertStrictSqlCreate,
  bytesEqual,
  closedSqlAppendResult,
  generateIncarnation,
  initialChunkRanges,
  normalizeProducerRetryIdentity,
  preparedCreateDataLength,
  prepareForkDataWithTail,
  streamStorageState,
  validateReadOffset,
} from "./sql-storage-utils.js";
import {
  resolveSqlLogicalBytes as resolveMaxLogicalBytes,
  resolveSqlValueBytes as resolveMaxSqlBytes,
  SQL_STREAM_MUTATION_GUARD_WHERE,
  sqlStreamMutationGuard as streamMutationGuard,
  sqlStreamMutationGuardValues as streamMutationGuardValues,
} from "./sql-stream-invariants.js";
import {
  notifyDeletedSqlWaiters as notifyDeletedWaiters,
  type SqlWaiter as Waiter,
  waitForSqlChange as waitForChange,
} from "./sql-waiters.js";
import {
  initializeSqliteStreamsSchema,
  SQL_STREAMS_FORMAT_VERSION,
  SQL_STREAMS_META_SCHEMA,
  SQLITE_STREAMS_SCHEMA,
} from "./sqlite-schema.js";
import {
  assertStreamLive,
  inheritedExpiration,
  normalizeForkSubOffset,
  prepareInitialData,
  resolveCreateContentType,
  validateAppendContentType,
  validateAppendSeq,
  validateIdempotentCreate,
} from "./utils.js";

type StreamRow = {
  path: string;
  incarnation: StreamIncarnation;
  identity_json: string | null;
  content_type: string;
  ttl_seconds: number | null;
  expires_at: string | null;
  created_at: number;
  last_accessed_at: number | null;
  next_offset: Offset;
  last_seq: string | null;
  producer_id: string | null;
  producer_epoch: number;
  next_producer_sequence: number;
  append_count: number;
  closed: number;
  forked_from: string | null;
  fork_offset: Offset | null;
  fork_sub_offset: number | null;
  child_count: number;
  deleted: number;
};

type ChunkRow = SqlChunkRow;

type ProducerRow = {
  epoch: number;
  seq: number;
};

type ProducerAppendRow = {
  append_index: number;
  start_offset: Offset;
  end_offset: Offset;
  data_length: number;
  closed: number;
  retry_metadata: string | null;
  submission_id: string | null;
  attempt_id: string | null;
};

type PreparedCreate = {
  readonly contentType: string;
  readonly incarnation: StreamIncarnation;
  readonly ttlSeconds?: number;
  readonly expiresAt?: string;
  readonly data: Uint8Array;
  readonly appendEndPositions: readonly number[];
  readonly appendCount: number;
  readonly nextOffset: Offset;
  readonly closed: boolean;
  readonly forkSource?: StreamRow;
  readonly forkedFrom?: string;
  readonly forkOffset?: Offset;
  readonly forkSubOffset?: number;
  readonly streamIdentityJson?: string;
};

type PreparedAppendPayload = {
  readonly data: Uint8Array;
  readonly appendCount: number;
  readonly nextOffset: Offset;
  readonly appended: boolean;
};

type ProducerAppendReceiptOffsets = {
  readonly startOffset: Offset;
  readonly endOffset: Offset;
  readonly closed: boolean;
};

const guardedStreamWhere = SQL_STREAM_MUTATION_GUARD_WHERE;
const foldCheckpointSql = createFoldCheckpointSql(guardedStreamWhere);

const assertSqliteChangedOneRow = (
  sql: SqlStorage,
  operation: string,
  path: string
): void => {
  const row = sql
    .exec<{ changed: number }>("SELECT changes() AS changed")
    .one();
  if (row.changed !== 1) {
    throw new StreamConflictError(`stream ${operation}: ${path}`);
  }
};

type ReadWindow = {
  readonly messages: StreamMessage[];
  readonly nextOffset: Offset;
  readonly upToDate: boolean;
};

export type SqliteStoreOptions = {
  /**
   * max bytes for one stored stream chunk.
   * NOTE: one append may spill into multiple chunk rows; each stored row stays below Cloudflare's SQL row and BLOB ceiling.
   */
  readonly maxChunkBytes?: number;
  /**
   * max stream bytes returned from one read.
   * NOTE: reads stop before the durable tail when the window fills; resume from the returned `nextOffset` until `upToDate` is true.
   */
  readonly maxReadBytes?: number;
  /**
   * max logical bytes accepted by one put or append before storage chunking.
   * NOTE: this bounds one API call; each stored chunk still stays under `maxChunkBytes`.
   * NOTE: `maxAppendBytes / maxChunkBytes` must stay near the default chunk count so one logical write cannot create an unbounded sql transaction.
   */
  readonly maxAppendBytes?: number;
  /**
   * max UTF-16 code units accepted for one fold checkpoint.
   * NOTE: this defaults to the canonical batch ceiling so checkpoint preparation and its synchronous transaction stay inside the fixed Worker isolate memory limit.
   */
  readonly maxCheckpointStringLength?: number;
  /**
   * max chunk rows written by one fold-checkpoint transaction.
   * NOTE: construction fails when `maxCheckpointStringLength` could exceed this bound.
   */
  readonly maxCheckpointChunks?: number;
  /**
   * require every append to use a stream-wide producer acquired through `acquireProducer` and the stream incarnation returned by the claim.
   * NOTE: enable this for canonical transcripts; per-producer idempotency without a claim stays available only for generic stream use.
   */
  readonly requireProducerClaim?: boolean;
};

export type StrictSqliteStoreOptions = Omit<
  SqliteStoreOptions,
  "requireProducerClaim"
>;

export const DEFAULT_SQLITE_MAX_CHUNK_BYTES = 512 * 1024;
export const DEFAULT_SQLITE_MAX_READ_BYTES = DEFAULT_SQLITE_MAX_CHUNK_BYTES;
/**
 * default ceiling for one put, fork result, or append before it reaches SQL.
 * NOTE: this mirrors the 12 MiB batch ceiling used upstream; larger tool or message output belongs upstream of persistence.
 */
export const DEFAULT_SQLITE_MAX_APPEND_BYTES = 12 * 1024 * 1024;
/**
 * encoded-byte ceiling for strict transcript appends.
 * NOTE: three encoded bytes per serialized string unit keeps the 12 MiB string ceiling within the SQL spill envelope, including non-ascii records.
 */
export const DEFAULT_SQLITE_STRICT_MAX_APPEND_BYTES =
  CONVERSATION_MAX_ENCODED_BATCH_BYTES;
export const DEFAULT_SQLITE_MAX_CHECKPOINT_STRING_LENGTH =
  CONVERSATION_MAX_BATCH_STRING_LENGTH;
export const DEFAULT_SQLITE_MAX_CHECKPOINT_CHUNKS = Math.ceil(
  DEFAULT_SQLITE_MAX_CHECKPOINT_STRING_LENGTH / FOLD_CHECKPOINT_CHUNK_LENGTH
);
const MAX_SQLITE_CHUNKS_PER_WRITE = Math.ceil(
  DEFAULT_SQLITE_STRICT_MAX_APPEND_BYTES / DEFAULT_SQLITE_MAX_CHUNK_BYTES
);
const MAX_SQLITE_APPEND_GROUPS_PER_READ = 1024;

const isRowExpired = (row: {
  ttl_seconds: number | null;
  expires_at: string | null;
  created_at: number;
  last_accessed_at: number | null;
}): boolean =>
  isExpired({
    ttlSeconds: row.ttl_seconds ?? undefined,
    expiresAt: row.expires_at ?? undefined,
    createdAt: row.created_at,
    lastAccessedAt: row.last_accessed_at ?? undefined,
  });

const resolvePositiveSafeInteger = (name: string, value: number): number => {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new RangeError(`${name} must be a positive safe integer`);
  }
  return value;
};

const assertSqliteAppendPrecondition = (
  precondition: SqlAppendOptions["precondition"]
): void => {
  if (precondition === undefined) {
    return;
  }
  if (precondition.kind !== "sync") {
    throw new StreamConflictError(
      "SQLite append preconditions require a synchronous assertion"
    );
  }
  precondition.assert();
};

/**
 * sqlite store backed by stream metadata rows, keyed producer state rows, and bounded append chunks.
 * NOTE: producer idempotency state lives in `stream_producers`, keeping the stream metadata row bounded.
 * NOTE: one append may spill into multiple bounded chunk rows while keeping one logical append index.
 */
export class SqliteStore implements SqlStreamStore {
  private readonly sql: SqlStorage;
  private readonly transactionSync: <T>(operation: () => T) => T;
  private readonly maxChunkBytes: number;
  private readonly maxReadBytes: number;
  private readonly maxAppendBytes: number;
  private readonly maxCheckpointStringLength: number;
  private readonly maxCheckpointChunks: number;
  readonly producerClaimsRequired: boolean;
  private readonly waiters = new Map<string, Waiter[]>();
  private readonly streamCache = new Map<string, { contentType: string }>();

  private static chunkSchema = `
    CREATE TABLE IF NOT EXISTS stream_chunks (
      path TEXT NOT NULL,
      incarnation TEXT NOT NULL,
      append_index INTEGER NOT NULL,
      chunk_index INTEGER NOT NULL CHECK (chunk_index >= 0),
      chunk_count INTEGER NOT NULL CHECK (chunk_count > 0),
      start_pos INTEGER NOT NULL,
      end_pos INTEGER NOT NULL,
      start_offset TEXT NOT NULL,
      end_offset TEXT NOT NULL,
      data BLOB NOT NULL,
      PRIMARY KEY (path, incarnation, start_pos)
    );
    CREATE INDEX IF NOT EXISTS stream_chunks_by_end
      ON stream_chunks(path, incarnation, end_pos);
    CREATE INDEX IF NOT EXISTS stream_chunks_by_append
      ON stream_chunks(path, incarnation, append_index, chunk_index);
  `;

  private static producerSchema = `
    CREATE TABLE IF NOT EXISTS stream_producers (
      path TEXT NOT NULL,
      incarnation TEXT NOT NULL,
      producer_id TEXT NOT NULL,
      epoch INTEGER NOT NULL,
      seq INTEGER NOT NULL,
      PRIMARY KEY (path, incarnation, producer_id)
    );
  `;

  private static producerAppendSchema = `
    CREATE TABLE IF NOT EXISTS stream_producer_appends (
      path TEXT NOT NULL,
      incarnation TEXT NOT NULL,
      producer_id TEXT NOT NULL,
      epoch INTEGER NOT NULL,
      seq INTEGER NOT NULL,
      append_index INTEGER NOT NULL,
      start_offset TEXT NOT NULL,
      end_offset TEXT NOT NULL,
      data_length INTEGER NOT NULL,
      closed INTEGER NOT NULL DEFAULT 0,
      retry_metadata TEXT,
      submission_id TEXT,
      attempt_id TEXT,
      PRIMARY KEY (path, incarnation, producer_id, epoch, seq)
    );
  `;

  private static foldCheckpointSchema = `
    CREATE TABLE IF NOT EXISTS stream_fold_checkpoints (
      path TEXT PRIMARY KEY,
      head_offset TEXT NOT NULL,
      incarnation TEXT NOT NULL,
      format_version INTEGER NOT NULL,
      data TEXT,
      chunk_count INTEGER CHECK (chunk_count IS NULL OR chunk_count > 0)
    );
  `;

  private static foldCheckpointChunkSchema = `
    CREATE TABLE IF NOT EXISTS stream_fold_checkpoint_chunks (
      path TEXT NOT NULL,
      head_offset TEXT NOT NULL,
      incarnation TEXT NOT NULL,
      format_version INTEGER NOT NULL,
      chunk_index INTEGER NOT NULL CHECK (chunk_index >= 0),
      data TEXT NOT NULL,
      PRIMARY KEY (path, head_offset, incarnation, format_version, chunk_index)
    );
  `;

  private static formatVersionSchema = `
    CREATE TABLE IF NOT EXISTS __durable_cf_streams_schema_guard (
      value INTEGER NOT NULL CHECK(value = 0)
    );

    INSERT INTO __durable_cf_streams_schema_guard(value)
    SELECT 1
    WHERE EXISTS (
      SELECT 1 FROM sqlite_master
      WHERE type = 'table'
        AND name IN ('streams', 'stream_chunks', 'stream_producers')
    )
      AND NOT EXISTS (SELECT 1 FROM stream_meta WHERE key = 'format_version');

    INSERT INTO __durable_cf_streams_schema_guard(value)
    SELECT 1
    WHERE EXISTS (
      SELECT 1 FROM stream_meta
      WHERE key = 'format_version'
        AND value <> '${SQL_STREAMS_FORMAT_VERSION}'
    );

    DROP TABLE __durable_cf_streams_schema_guard;

    INSERT OR IGNORE INTO stream_meta (key, value)
    SELECT 'format_version', '${SQL_STREAMS_FORMAT_VERSION}'
    WHERE NOT EXISTS (
      SELECT 1 FROM sqlite_master
      WHERE type = 'table'
        AND name IN ('streams', 'stream_chunks', 'stream_producers')
    );
  `;

  static schema = `${SQL_STREAMS_META_SCHEMA};
${SqliteStore.formatVersionSchema}
${SQLITE_STREAMS_SCHEMA};
${SqliteStore.chunkSchema}
${SqliteStore.producerSchema}
${SqliteStore.producerAppendSchema}
${SqliteStore.foldCheckpointSchema}
${SqliteStore.foldCheckpointChunkSchema}`;

  constructor(storage: DurableObjectStorage, options?: SqliteStoreOptions) {
    this.sql = storage.sql;
    this.transactionSync = (operation) => storage.transactionSync(operation);
    this.maxChunkBytes = resolveMaxSqlBytes(
      "maxChunkBytes",
      options?.maxChunkBytes ?? DEFAULT_SQLITE_MAX_CHUNK_BYTES
    );
    this.maxReadBytes = resolveMaxSqlBytes(
      "maxReadBytes",
      options?.maxReadBytes ?? DEFAULT_SQLITE_MAX_READ_BYTES
    );
    this.maxAppendBytes = resolveMaxLogicalBytes(
      "maxAppendBytes",
      options?.maxAppendBytes ?? DEFAULT_SQLITE_MAX_APPEND_BYTES,
      this.maxChunkBytes,
      MAX_SQLITE_CHUNKS_PER_WRITE
    );
    this.maxCheckpointChunks = resolvePositiveSafeInteger(
      "maxCheckpointChunks",
      options?.maxCheckpointChunks ?? DEFAULT_SQLITE_MAX_CHECKPOINT_CHUNKS
    );
    this.maxCheckpointStringLength = resolveFoldCheckpointStringLength(
      "maxCheckpointStringLength",
      options?.maxCheckpointStringLength ??
        DEFAULT_SQLITE_MAX_CHECKPOINT_STRING_LENGTH,
      this.maxCheckpointChunks
    );
    this.producerClaimsRequired = options?.requireProducerClaim === true;
  }

  initialize(): void {
    initializeSqliteStreamsSchema(this.sql);
    this.sql.exec(SqliteStore.chunkSchema);
    this.sql.exec(SqliteStore.producerSchema);
    this.sql.exec(SqliteStore.producerAppendSchema);
    this.sql.exec(SqliteStore.foldCheckpointSchema);
    this.sql.exec(SqliteStore.foldCheckpointChunkSchema);
  }

  /**
   * commits stream metadata and chunk rows together.
   * NOTE: failed chunk writes fail before a stream row claims bytes that were never stored.
   */
  private writeTransaction<T>(operation: () => T): T {
    return this.transactionSync(operation);
  }

  private touchStream(path: string, row: StreamRow): StreamRow {
    if (row.ttl_seconds === null) {
      return row;
    }

    const lastAccessedAt = Date.now();
    this.sql.exec(
      `UPDATE streams SET last_accessed_at = ? WHERE ${guardedStreamWhere}`,
      lastAccessedAt,
      ...streamMutationGuardValues(path, streamMutationGuard(row))
    );
    assertSqliteChangedOneRow(this.sql, "touch conflicted", path);
    return { ...row, last_accessed_at: lastAccessedAt };
  }

  private expireStream(path: string, row: StreamRow): StreamRow | null {
    if (row.child_count > 0) {
      this.writeTransaction(() => {
        this.sql.exec(
          `UPDATE streams SET deleted = 1 WHERE ${guardedStreamWhere}`,
          ...streamMutationGuardValues(path, streamMutationGuard(row))
        );
        assertSqliteChangedOneRow(this.sql, "expire conflicted", path);
      });
      this.notifyDeleted(path);
      return { ...row, deleted: 1 };
    }

    this.hardDelete(path, row);
    return null;
  }

  private hardDelete(path: string, row: StreamRow): void {
    const deletedPaths: string[] = [];
    this.writeTransaction(() => {
      this.hardDeleteInTransaction(path, row, deletedPaths);
    });
    for (const deletedPath of deletedPaths) {
      this.notifyDeleted(deletedPath);
    }
  }

  private hardDeleteInTransaction(
    path: string,
    row: StreamRow,
    deletedPaths: string[]
  ): void {
    this.sql.exec(
      "DELETE FROM stream_producers WHERE path = ? AND incarnation = ?",
      path,
      row.incarnation
    );
    this.sql.exec(
      "DELETE FROM stream_producer_appends WHERE path = ? AND incarnation = ?",
      path,
      row.incarnation
    );
    this.sql.exec(
      "DELETE FROM stream_chunks WHERE path = ? AND incarnation = ?",
      path,
      row.incarnation
    );
    this.sql.exec(
      "DELETE FROM stream_fold_checkpoint_chunks WHERE path = ? AND incarnation = ?",
      path,
      row.incarnation
    );
    this.sql.exec(
      "DELETE FROM stream_fold_checkpoints WHERE path = ? AND incarnation = ?",
      path,
      row.incarnation
    );
    this.sql.exec(
      `DELETE FROM streams WHERE ${guardedStreamWhere}`,
      ...streamMutationGuardValues(path, streamMutationGuard(row))
    );
    assertSqliteChangedOneRow(this.sql, "delete conflicted", path);
    deletedPaths.push(path);
    this.releaseParentInTransaction(row.forked_from ?? undefined, deletedPaths);
  }

  private releaseParentInTransaction(
    parentPath: string | undefined,
    deletedPaths: string[]
  ): void {
    if (!parentPath) {
      return;
    }

    const rows = this.sql
      .exec("SELECT * FROM streams WHERE path = ?", parentPath)
      .toArray() as StreamRow[];
    if (rows.length === 0) {
      return;
    }

    const parent = rows[0] as StreamRow;
    const childCount = Math.max(0, parent.child_count - 1);
    this.sql.exec(
      `UPDATE streams SET child_count = ? WHERE ${guardedStreamWhere}`,
      childCount,
      ...streamMutationGuardValues(parentPath, streamMutationGuard(parent))
    );
    assertSqliteChangedOneRow(
      this.sql,
      "parent release conflicted",
      parentPath
    );
    if (parent.deleted === 1 && childCount === 0) {
      this.hardDeleteInTransaction(
        parentPath,
        { ...parent, child_count: childCount },
        deletedPaths
      );
    }
  }

  private getStreamRow(path: string): StreamRow | null {
    const rows = this.sql
      .exec("SELECT * FROM streams WHERE path = ?", path)
      .toArray() as StreamRow[];

    if (rows.length === 0) {
      return null;
    }

    const row = rows[0] as StreamRow;
    if (isRowExpired(row)) {
      return this.expireStream(path, row);
    }

    this.streamCache.set(path, { contentType: row.content_type });
    return row;
  }

  private prepareCreate(options: SqlPutOptions): PreparedCreate {
    if (options.forkedFrom === undefined) {
      const prepared = prepareInitialData(options);
      this.assertAppendSize(prepared.data.length);
      this.assertJsonReadSize(
        resolveCreateContentType(options),
        prepared.data.length
      );
      return {
        ...prepared,
        appendEndPositions:
          prepared.data.length > 0 ? [prepared.data.length] : [],
        incarnation: generateIncarnation(),
        contentType: resolveCreateContentType(options),
        ttlSeconds: options.ttlSeconds,
        expiresAt: options.expiresAt,
        closed: options.closed === true,
        streamIdentityJson: options.streamIdentityJson,
      };
    }

    return this.prepareForkCreate(options, options.forkedFrom);
  }

  private incrementForkParentChildCount(prepared: PreparedCreate): void {
    if (
      prepared.forkedFrom === undefined ||
      prepared.forkSource === undefined
    ) {
      return;
    }
    this.sql.exec(
      `UPDATE streams SET child_count = child_count + 1 WHERE ${guardedStreamWhere}`,
      ...streamMutationGuardValues(
        prepared.forkedFrom,
        streamMutationGuard(prepared.forkSource)
      )
    );
    assertSqliteChangedOneRow(
      this.sql,
      "fork parent update conflicted",
      prepared.forkedFrom
    );
  }

  /**
   * copy a fork prefix into the child stream.
   * NOTE: linked parent chunks would save space, but v1 keeps delete and fork lifetime local by giving the child its own bytes.
   */
  private prepareForkCreate(
    options: SqlPutOptions,
    sourcePath: string
  ): PreparedCreate {
    const source = this.getStreamRow(sourcePath);
    if (!source) {
      throw new StreamNotFoundError(sourcePath);
    }
    if (source.deleted === 1) {
      throw new StreamConflictError("fork source is gone");
    }
    validateAppendContentType(source.content_type, options.contentType);

    const forkOffset = options.forkOffset ?? source.next_offset;
    const forkSubOffset = normalizeForkSubOffset(options.forkSubOffset);
    const sourceData = this.readForkSourceBytes(
      sourcePath,
      source.next_offset,
      forkOffset,
      source.content_type,
      forkSubOffset,
      source.incarnation
    );
    let prepared: ReturnType<typeof prepareForkDataWithTail>;
    try {
      prepared = prepareForkDataWithTail(
        sourceData,
        forkOffset,
        source.next_offset,
        source.content_type,
        forkSubOffset,
        options.data
      );
    } catch (error) {
      this.rethrowTruncatedForkPayloadTooLarge(
        error,
        source.next_offset,
        forkSubOffset
      );
      throw error;
    }
    this.assertAppendSize(prepared.data.length);
    this.assertJsonReadSize(source.content_type, prepared.data.length);
    const { ttlSeconds, expiresAt } = inheritedExpiration(
      {
        ttlSeconds: source.ttl_seconds ?? undefined,
        expiresAt: source.expires_at ?? undefined,
      },
      options
    );
    const createLength = preparedCreateDataLength(
      options.data,
      source.content_type
    );
    const prefixLength = prepared.data.length - createLength;
    const appendEndPositions = this.readAppendEndPositions(
      sourcePath,
      source.incarnation,
      prefixLength
    );
    if (prefixLength > 0 && appendEndPositions.at(-1) !== prefixLength) {
      appendEndPositions.push(prefixLength);
    }
    if (createLength > 0) {
      appendEndPositions.push(prepared.data.length);
    }

    return {
      ...prepared,
      appendEndPositions,
      incarnation: generateIncarnation(),
      contentType: source.content_type,
      ttlSeconds,
      expiresAt,
      closed: false,
      forkSource: source,
      forkedFrom: sourcePath,
      forkOffset,
      forkSubOffset,
      streamIdentityJson: options.streamIdentityJson,
    };
  }

  private idempotentCreateResult(
    existing: StreamRow,
    options: SqlPutOptions
  ): SqlPutResult {
    if (existing.deleted === 1) {
      throw new StreamConflictError("stream is gone");
    }

    validateIdempotentCreate(
      {
        contentType: existing.content_type,
        ttlSeconds: existing.ttl_seconds ?? undefined,
        expiresAt: existing.expires_at ?? undefined,
        closed: existing.closed === 1,
        forkedFrom: existing.forked_from ?? undefined,
        forkOffset: existing.fork_offset ?? undefined,
        forkSubOffset: existing.fork_sub_offset ?? undefined,
      },
      options
    );
    if (
      options.streamIdentityJson !== undefined &&
      existing.identity_json !== options.streamIdentityJson
    ) {
      throw new StreamConflictError(
        `stream identity conflicts: ${existing.path}`
      );
    }
    if (!this.producerClaimsRequired) {
      this.assertIdempotentCreateData(existing, options);
    }

    return {
      created: false,
      incarnation: existing.incarnation,
      nextOffset: existing.next_offset,
      contentType: existing.content_type,
      closed: existing.closed === 1,
    };
  }

  private assertIdempotentCreateData(
    existing: StreamRow,
    options: SqlPutOptions
  ): void {
    const requested = this.prepareCreate(options);
    if (offsetToBytePos(existing.next_offset) > this.maxAppendBytes) {
      throw new StreamConflictError(
        `stream create payload conflicts: ${existing.path}`
      );
    }
    const stored = this.readBytes(
      existing.path,
      existing.next_offset,
      existing.incarnation
    );
    if (!bytesEqual(stored, requested.data)) {
      throw new StreamConflictError(
        `stream create payload conflicts: ${existing.path}`
      );
    }
  }

  put(path: string, options: SqlPutOptions): Promise<SqlPutResult> {
    assertStrictSqlCreate(path, this.producerClaimsRequired, options);
    const existing = this.getStreamRow(path);

    if (existing) {
      assertStreamIncarnation(
        path,
        existing.incarnation,
        options.expectedIncarnation
      );
      return Promise.resolve(this.idempotentCreateResult(existing, options));
    }

    if (options.expectedIncarnation !== undefined) {
      throw new StreamConflictError(`stream incarnation is stale: ${path}`);
    }

    const prepared = this.prepareCreate(options);
    const now = Date.now();
    try {
      this.writeTransaction(() => {
        this.incrementForkParentChildCount(prepared);

        this.sql.exec(
          `INSERT INTO streams (path, incarnation, identity_json, content_type, ttl_seconds, expires_at, created_at, last_accessed_at, next_offset, last_seq, producer_id, producer_epoch, next_producer_sequence, append_count, closed, forked_from, fork_offset, fork_sub_offset, child_count, deleted)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          path,
          prepared.incarnation,
          prepared.streamIdentityJson ?? null,
          prepared.contentType,
          prepared.ttlSeconds ?? null,
          prepared.expiresAt ?? null,
          now,
          now,
          prepared.nextOffset,
          null,
          null,
          0,
          0,
          prepared.appendCount,
          prepared.closed ? 1 : 0,
          prepared.forkedFrom ?? null,
          prepared.forkOffset ?? null,
          prepared.forkSubOffset ?? null,
          0,
          0
        );
        assertSqliteChangedOneRow(this.sql, "create conflicted", path);
        this.insertInitialChunks(
          path,
          prepared.incarnation,
          prepared.data,
          prepared.appendEndPositions,
          prepared.nextOffset
        );
      });
    } catch (error) {
      rethrowSqlPayloadTooLargeError(
        error,
        Math.min(prepared.data.length, this.maxChunkBytes)
      );
    }

    this.streamCache.set(path, { contentType: prepared.contentType });
    return Promise.resolve({
      created: true,
      incarnation: prepared.incarnation,
      nextOffset: prepared.nextOffset,
      contentType: prepared.contentType,
      closed: prepared.closed,
    });
  }

  append(
    path: string,
    data: Uint8Array,
    options?: SqlAppendOptions
  ): Promise<SqlAppendResult> {
    const stream = this.getStreamRow(path);
    if (!stream) {
      throw new StreamNotFoundError(path);
    }
    assertStreamLive(path, { deleted: stream.deleted === 1 });
    assertStreamIncarnation(
      path,
      stream.incarnation,
      options?.expectedIncarnation
    );
    assertStrictSqlAppend(path, this.producerClaimsRequired, options);
    assertAppendPreconditionSubmission(path, options);
    this.assertProducerClaimReady(path, stream);

    const producerDecision = this.evaluateProducerDecision(
      stream,
      options?.producer
    );
    if (data.length > 0) {
      validateAppendContentType(stream.content_type, options?.contentType);
    }

    const append = this.prepareAppendPayload(
      data,
      stream.content_type,
      stream.append_count,
      stream.next_offset
    );
    const shouldClose = options?.close === true;
    this.assertMeaningfulAppend(append, shouldClose);
    const duplicateResult = this.duplicateAppendResult(
      path,
      stream,
      append,
      shouldClose,
      producerDecision,
      options
    );
    if (duplicateResult !== undefined) {
      return Promise.resolve(duplicateResult);
    }

    const closedResult = this.closedAppendResult(
      path,
      stream,
      data,
      append,
      shouldClose,
      producerDecision,
      options
    );
    if (closedResult !== undefined) {
      return Promise.resolve(closedResult);
    }
    validateAppendSeq(stream.last_seq ?? undefined, options?.seq);

    this.commitAppend(
      path,
      stream,
      append,
      shouldClose,
      producerDecision,
      options
    );

    this.notifyWaitersAfterCommit(
      path,
      append.nextOffset,
      stream.content_type,
      stream.incarnation,
      shouldClose
    );

    return Promise.resolve(
      appendResultWithOffset(
        stream.incarnation,
        stream.next_offset,
        append.nextOffset,
        shouldClose,
        append.appended,
        producerDecision
      )
    );
  }

  private duplicateAppendResult(
    path: string,
    stream: StreamRow,
    append: PreparedAppendPayload,
    shouldClose: boolean,
    producerDecision: ProducerAppendDecision,
    options: SqlAppendOptions | undefined
  ): SqlAppendResult | undefined {
    if (producerDecision._tag !== "Duplicate") {
      return;
    }
    const retry = this.assertProducerRetryMatches(
      path,
      options?.producer,
      append,
      shouldClose,
      stream.incarnation,
      options?.producerRetryMetadata,
      options?.submission,
      this.producerClaimsRequired || stream.closed !== 1
    );
    this.touchStream(path, stream);
    return {
      incarnation: stream.incarnation,
      offset: retry.startOffset,
      nextOffset: retry.endOffset,
      producer: producerDecision.result,
      closed: retry.closed,
      appended: false,
    };
  }

  private closedAppendResult(
    path: string,
    stream: StreamRow,
    data: Uint8Array,
    append: PreparedAppendPayload,
    shouldClose: boolean,
    producerDecision: ProducerAppendDecision,
    options: SqlAppendOptions | undefined
  ): SqlAppendResult | undefined {
    if (stream.closed !== 1) {
      return;
    }
    if (options?.producer !== undefined) {
      const retry = this.closedProducerRetry(
        path,
        stream,
        append,
        shouldClose,
        options
      );
      this.touchStream(path, stream);
      return {
        incarnation: stream.incarnation,
        offset: retry.startOffset,
        nextOffset: retry.endOffset,
        producer: { ...options.producer, duplicate: true },
        closed: retry.closed,
        appended: false,
      };
    }
    const result = closedSqlAppendResult(
      path,
      stream.next_offset,
      true,
      data,
      options,
      producerDecision,
      stream.incarnation
    );
    if (result !== undefined) {
      this.touchStream(path, stream);
    }
    return result;
  }

  private closedProducerRetry(
    path: string,
    stream: StreamRow,
    append: PreparedAppendPayload,
    shouldClose: boolean,
    options: SqlAppendOptions
  ): ProducerAppendReceiptOffsets {
    try {
      return this.assertProducerRetryMatches(
        path,
        options.producer,
        append,
        shouldClose,
        stream.incarnation,
        options.producerRetryMetadata,
        options.submission,
        this.producerClaimsRequired
      );
    } catch (error) {
      if (!(error instanceof StreamConflictError)) {
        throw error;
      }
      throw new StreamClosedError(path, stream.next_offset);
    }
  }

  private commitAppend(
    path: string,
    stream: StreamRow,
    append: PreparedAppendPayload,
    shouldClose: boolean,
    producerDecision: ProducerAppendDecision,
    options: SqlAppendOptions | undefined
  ): void {
    try {
      this.writeTransaction(() => {
        assertSqliteAppendPrecondition(options?.precondition);
        const touched = this.touchStream(path, stream);
        this.writeAppendRows(
          path,
          stream,
          append,
          shouldClose,
          producerDecision,
          options,
          touched.last_accessed_at
        );
      });
    } catch (error) {
      rethrowSqlPayloadTooLargeError(error, append.data.length);
    }
  }

  private writeAppendRows(
    path: string,
    stream: StreamRow,
    append: PreparedAppendPayload,
    shouldClose: boolean,
    producerDecision: ProducerAppendDecision,
    options: SqlAppendOptions | undefined,
    lastAccessedAt: number | null
  ): void {
    const nextProducerSequence =
      stream.producer_id !== null && producerDecision._tag === "Accepted"
        ? stream.next_producer_sequence + 1
        : stream.next_producer_sequence;

    this.insertAppendChunks(
      path,
      stream.incarnation,
      stream.next_offset,
      append
    );
    this.writeProducerState(
      path,
      stream.incarnation,
      producerDecision,
      stream.producer_id !== null
    );
    this.writeProducerAppend(
      path,
      stream.incarnation,
      stream.next_offset,
      append,
      producerDecision,
      shouldClose,
      options?.producerRetryMetadata,
      options?.submission
    );
    this.sql.exec(
      `UPDATE streams SET next_offset = ?, append_count = ?, last_seq = ?, closed = ?, last_accessed_at = ?, next_producer_sequence = ? WHERE ${guardedStreamWhere}`,
      append.nextOffset,
      append.appendCount,
      options?.seq ?? stream.last_seq,
      shouldClose ? 1 : 0,
      lastAccessedAt,
      nextProducerSequence,
      ...streamMutationGuardValues(path, streamMutationGuard(stream))
    );
    assertSqliteChangedOneRow(
      this.sql,
      "changed before append committed",
      path
    );
  }

  acquireProducer(path: string, producerId: string): Promise<ProducerClaim> {
    if (producerId.length === 0) {
      throw new InvalidProducerError("Producer-Id must not be empty");
    }

    const stream = this.getStreamRow(path);
    if (!stream) {
      throw new StreamNotFoundError(path);
    }
    assertStreamLive(path, { deleted: stream.deleted === 1 });

    const epoch = stream.producer_epoch + 1;
    this.writeTransaction(() => {
      this.sql.exec(
        `UPDATE streams SET producer_id = ?, producer_epoch = ?, next_producer_sequence = 0 WHERE ${guardedStreamWhere}`,
        producerId,
        epoch,
        ...streamMutationGuardValues(path, streamMutationGuard(stream))
      );
      assertSqliteChangedOneRow(this.sql, "producer claim conflicted", path);
    });

    return Promise.resolve({
      id: producerId,
      epoch,
      nextSeq: 0,
      incarnation: stream.incarnation,
      nextOffset: stream.next_offset,
    });
  }

  putFoldCheckpoint(path: string, checkpoint: FoldCheckpoint): Promise<void> {
    const stream = this.getStreamRow(path);
    if (!stream) {
      throw new StreamNotFoundError(path);
    }
    const prepared = prepareFoldCheckpointWrite(
      path,
      checkpoint,
      {
        incarnation: stream.incarnation,
        nextOffset: stream.next_offset,
        deleted: stream.deleted === 1,
      },
      this.maxCheckpointStringLength
    );
    // NOTE: reject before opening the transaction so one accepted checkpoint cannot create an unbounded synchronous write.
    if (prepared.chunks.length > this.maxCheckpointChunks) {
      throw new RangeError(
        `fold checkpoint requires ${prepared.chunks.length} chunks; maxCheckpointChunks is ${this.maxCheckpointChunks}`
      );
    }

    const guard = streamMutationGuard(stream);
    const guardValues = streamMutationGuardValues(path, guard);

    this.writeTransaction(() => {
      this.sql.exec(foldCheckpointSql.deleteChunks, path, ...guardValues);
      for (const [index, chunk] of prepared.chunks.entries()) {
        this.sql.exec(
          foldCheckpointSql.insertChunk,
          path,
          checkpoint.offset,
          checkpoint.incarnation,
          checkpoint.formatVersion,
          index,
          chunk,
          ...guardValues
        );
      }
      this.sql.exec(
        foldCheckpointSql.upsert,
        path,
        checkpoint.offset,
        checkpoint.incarnation,
        checkpoint.formatVersion,
        prepared.inlineData,
        prepared.chunkCount,
        ...guardValues,
        ...guardValues
      );
      assertSqliteChangedOneRow(this.sql, "fold checkpoint conflicted", path);
    });
    return Promise.resolve();
  }

  getFoldCheckpoint(
    path: string,
    options?: GetFoldCheckpointOptions
  ): Promise<FoldCheckpoint | null> {
    const checkpoint = this.writeTransaction(() => {
      const row = this.sql
        .exec(FOLD_CHECKPOINT_SELECT_SQL, path)
        .toArray()[0] as FoldCheckpointRow | undefined;
      if (row === undefined) {
        return null;
      }
      if (!isFoldCheckpointAtOrBefore(row.head_offset, options)) {
        return null;
      }

      const data = row.data;
      if (data === null) {
        const chunks = this.sql
          .exec(
            FOLD_CHECKPOINT_CHUNKS_SELECT_SQL,
            path,
            row.head_offset,
            row.incarnation,
            row.format_version
          )
          .toArray() as FoldCheckpointChunkRow[];
        return materializeFoldCheckpoint(path, row, chunks, options);
      }

      return materializeFoldCheckpoint(path, { ...row, data }, [], options);
    });

    return Promise.resolve(checkpoint);
  }

  get(path: string, options?: SqlGetOptions): Promise<SqlGetResult> {
    const stream = this.getStreamRow(path);
    if (!stream) {
      throw new StreamNotFoundError(path);
    }
    assertStreamLive(path, { deleted: stream.deleted === 1 });
    assertStreamIncarnation(
      path,
      stream.incarnation,
      options?.expectedIncarnation
    );
    const readStream =
      options?.renewTtl === false ? stream : this.touchStream(path, stream);

    const startOffset = options?.offset ?? initialOffset();
    const window = this.readWindow(
      path,
      startOffset,
      readStream.next_offset,
      readStream.content_type,
      readStream.incarnation
    );

    return Promise.resolve({
      messages: window.messages,
      incarnation: readStream.incarnation,
      nextOffset: window.nextOffset,
      upToDate: window.upToDate,
      cursor: calculateCursor(),
      etag: generateETag(path, startOffset, window.nextOffset),
      contentType: readStream.content_type,
      closed: readStream.closed === 1 && window.upToDate,
    });
  }

  head(path: string): Promise<SqlHeadResult | null> {
    const stream = this.getStreamRow(path);
    if (!stream) {
      return Promise.resolve(null);
    }
    assertStreamLive(path, { deleted: stream.deleted === 1 });

    return Promise.resolve({
      incarnation: stream.incarnation,
      contentType: stream.content_type,
      nextOffset: stream.next_offset,
      etag: generateETag(path, initialOffset(), stream.next_offset),
      closed: stream.closed === 1,
      ttlSeconds: stream.ttl_seconds ?? undefined,
      expiresAt: stream.expires_at ?? undefined,
    });
  }

  getStreamStorageState(path: string): Promise<StreamStorageState | null> {
    const stream = this.getStreamRow(path);
    if (!stream || stream.deleted === 1) {
      return Promise.resolve(null);
    }
    return Promise.resolve(streamStorageState(stream));
  }

  getAppendEndOffset(
    path: string,
    batchOffset: number,
    incarnation?: StreamIncarnation
  ): Promise<Offset | null> {
    if (batchOffset < 0) {
      return Promise.resolve(initialOffset());
    }
    const stream = this.getStreamRow(path);
    if (!stream || stream.deleted === 1) {
      return Promise.resolve(null);
    }
    assertStreamIncarnation(path, stream.incarnation, incarnation);
    if (batchOffset >= stream.append_count) {
      return Promise.resolve(null);
    }
    const rows = this.sql
      .exec(
        `SELECT chunk_index, chunk_count, end_offset FROM stream_chunks
         WHERE path = ? AND incarnation = ? AND append_index = ?
         ORDER BY chunk_index DESC LIMIT 1`,
        path,
        stream.incarnation,
        batchOffset + 1
      )
      .toArray() as {
      readonly chunk_index: number;
      readonly chunk_count: number;
      readonly end_offset: Offset;
    }[];
    const row = rows[0];
    if (row === undefined || row.chunk_index !== row.chunk_count - 1) {
      throw new StreamConflictError(
        `stream append chunks are incomplete: ${path}`
      );
    }
    return Promise.resolve(row.end_offset);
  }

  readAppendBatches(
    path: string,
    startAppendIndex: number,
    limit: number,
    incarnation?: StreamIncarnation,
    maxBytes = this.maxReadBytes
  ): Promise<readonly StreamAppendBatch[]> {
    if (
      !Number.isSafeInteger(startAppendIndex) ||
      startAppendIndex < 0 ||
      !Number.isSafeInteger(limit) ||
      limit <= 0 ||
      limit > MAX_SQLITE_APPEND_GROUPS_PER_READ ||
      !Number.isSafeInteger(maxBytes) ||
      maxBytes <= 0
    ) {
      throw new RangeError(
        `append batch reads require a non-negative start, a limit from 1 to ${MAX_SQLITE_APPEND_GROUPS_PER_READ}, and a positive byte budget`
      );
    }
    if (incarnation === undefined) {
      throw new StreamConflictError(`stream incarnation is missing: ${path}`);
    }
    const rows = this.sql
      .exec(
        `WITH append_sizes AS (
           SELECT append_index, SUM(end_pos - start_pos) AS byte_length
           FROM stream_chunks
           WHERE path = ? AND incarnation = ? AND append_index >= ? AND append_index < ?
           GROUP BY append_index
         ), append_window AS (
           SELECT append_index,
             ROW_NUMBER() OVER (ORDER BY append_index) AS row_number,
             SUM(byte_length) OVER (ORDER BY append_index) AS cumulative_bytes
           FROM append_sizes
         )
         SELECT chunks.append_index, chunks.incarnation, chunks.chunk_index, chunks.chunk_count,
           chunks.start_pos, chunks.end_pos, chunks.start_offset, chunks.end_offset, chunks.data
         FROM stream_chunks AS chunks
         JOIN append_window ON append_window.append_index = chunks.append_index
         WHERE chunks.path = ? AND chunks.incarnation = ?
           AND (append_window.row_number = 1 OR append_window.cumulative_bytes <= ?)
           AND EXISTS (SELECT 1 FROM streams WHERE streams.path = chunks.path AND streams.incarnation = chunks.incarnation AND streams.deleted = 0)
         ORDER BY chunks.append_index, chunks.chunk_index`,
        path,
        incarnation,
        startAppendIndex + 1,
        startAppendIndex + limit + 1,
        path,
        incarnation,
        maxBytes
      )
      .toArray() as ChunkRow[];
    const batches = readSqlAppendBatches(
      path,
      incarnation,
      startAppendIndex,
      rows
    );
    rows.length = 0;
    return Promise.resolve(batches);
  }

  delete(path: string): Promise<void> {
    const stream = this.getStreamRow(path);
    if (!stream) {
      return Promise.resolve();
    }

    assertStreamLive(path, { deleted: stream.deleted === 1 });

    if (stream.child_count > 0) {
      this.writeTransaction(() => {
        this.sql.exec(
          `UPDATE streams SET deleted = 1 WHERE ${guardedStreamWhere}`,
          ...streamMutationGuardValues(path, streamMutationGuard(stream))
        );
        assertSqliteChangedOneRow(this.sql, "delete conflicted", path);
      });
      this.notifyDeleted(path);
      return Promise.resolve();
    }

    this.hardDelete(path, stream);
    return Promise.resolve();
  }

  has(path: string): Promise<boolean> {
    const stream = this.getStreamRow(path);
    return Promise.resolve(stream !== null && stream.deleted !== 1);
  }

  waitForData(
    path: string,
    offset: Offset,
    timeoutMs: number,
    options?: SqlWaitOptions
  ): Promise<SqlWaitResult> {
    const stream = this.getStreamRow(path);
    if (!stream) {
      throw new StreamNotFoundError(path);
    }
    assertStreamLive(path, { deleted: stream.deleted === 1 });
    assertStreamIncarnation(
      path,
      stream.incarnation,
      options?.expectedIncarnation
    );
    const readStream =
      options?.renewTtl === false ? stream : this.touchStream(path, stream);

    const window = this.readWindow(
      path,
      offset,
      readStream.next_offset,
      readStream.content_type,
      readStream.incarnation
    );
    if (window.messages.length > 0) {
      return Promise.resolve({
        messages: window.messages,
        timedOut: false,
        incarnation: readStream.incarnation,
        closed: readStream.closed === 1 && window.upToDate,
      });
    }

    if (readStream.closed === 1) {
      return Promise.resolve({
        messages: [],
        timedOut: false,
        incarnation: readStream.incarnation,
        closed: true,
      });
    }

    return waitForChange(
      {
        add: (waiter) => {
          const pathWaiters = this.waiters.get(path) ?? [];
          pathWaiters.push(waiter);
          this.waiters.set(path, pathWaiters);
        },
        remove: (waiter) => {
          const currentWaiters = this.waiters.get(path) ?? [];
          const index = currentWaiters.indexOf(waiter);
          if (index !== -1) {
            currentWaiters.splice(index, 1);
            this.waiters.set(path, currentWaiters);
          }
        },
      },
      offset,
      timeoutMs,
      readStream.incarnation
    );
  }

  formatResponse(path: string, messages: StreamMessage[]): Uint8Array {
    const cached = this.streamCache.get(path);
    if (!cached) {
      return new Uint8Array(0);
    }

    if (messages.length === 0) {
      const isJson = isJsonContentType(cached.contentType);
      return isJson ? new TextEncoder().encode("[]") : new Uint8Array(0);
    }

    const combined = new Uint8Array(
      messages.reduce((acc, m) => acc + m.data.length, 0)
    );
    let offset = 0;
    for (const message of messages) {
      combined.set(message.data, offset);
      offset += message.data.length;
    }

    const isJson = isJsonContentType(cached.contentType);
    return isJson ? formatJsonResponse(combined) : combined;
  }

  private prepareAppendPayload(
    data: Uint8Array,
    contentType: string,
    appendCount: number,
    nextOffset: Offset
  ): PreparedAppendPayload {
    if (data.length === 0) {
      return { data, appendCount, nextOffset, appended: false };
    }

    const chunkData = isJsonContentType(contentType)
      ? processJsonAppend(new Uint8Array(0), data)
      : data;
    this.assertAppendSize(chunkData.length);
    this.assertJsonReadSize(contentType, chunkData.length);

    const nextPos = offsetToBytePos(nextOffset) + chunkData.length;
    return {
      data: chunkData,
      appendCount: appendCount + 1,
      nextOffset: formatOffset(appendCount + 1, nextPos),
      appended: true,
    };
  }

  private assertChunkSize(size: number): void {
    if (size > this.maxChunkBytes) {
      throw new PayloadTooLargeError(this.maxChunkBytes, size);
    }
  }

  private assertAppendSize(size: number): void {
    if (size > this.maxAppendBytes) {
      throw new PayloadTooLargeError(this.maxAppendBytes, size);
    }
  }

  private assertJsonReadSize(contentType: string, size: number): void {
    if (isJsonContentType(contentType) && size > this.maxReadBytes) {
      throw new PayloadTooLargeError(this.maxReadBytes, size);
    }
  }

  private assertMeaningfulAppend(
    append: PreparedAppendPayload,
    closed: boolean
  ): void {
    if (!(append.appended || closed)) {
      throw new StreamConflictError("empty append must close the stream");
    }
  }

  private getProducerState(
    stream: StreamRow,
    producer: SqlAppendOptions["producer"]
  ): ProducerState | undefined {
    if (producer === undefined) {
      return;
    }

    const rows = this.sql
      .exec(
        "SELECT epoch, seq FROM stream_producers WHERE path = ? AND incarnation = ? AND producer_id = ?",
        stream.path,
        stream.incarnation,
        producer.id
      )
      .toArray() as ProducerRow[];
    if (rows.length > 0) {
      const row = rows[0] as ProducerRow;
      return { epoch: row.epoch, seq: row.seq };
    }

    return;
  }

  private evaluateProducerDecision(
    stream: StreamRow,
    producer: SqlAppendOptions["producer"]
  ): ProducerAppendDecision {
    if (stream.producer_id !== null) {
      return evaluateClaimedProducerAppend(
        {
          id: stream.producer_id,
          epoch: stream.producer_epoch,
          nextSeq: stream.next_producer_sequence,
          incarnation: stream.incarnation,
          nextOffset: stream.next_offset,
        },
        producer
      );
    }

    const producerState = this.getProducerState(stream, producer);
    const producerStates =
      producer === undefined || producerState === undefined
        ? {}
        : { [producer.id]: producerState };
    return evaluateProducerAppend(producerStates, producer, "current");
  }

  private assertProducerClaimReady(path: string, stream: StreamRow): void {
    if (this.producerClaimsRequired && stream.producer_id === null) {
      throw new InvalidProducerError(
        `Producer claim required before appending to stream: ${path}`
      );
    }
  }

  private writeProducerState(
    path: string,
    incarnation: StreamIncarnation,
    decision: ProducerAppendDecision,
    claimed: boolean
  ): void {
    if (claimed || decision._tag !== "Accepted") {
      return;
    }

    this.sql.exec(
      `INSERT INTO stream_producers (path, incarnation, producer_id, epoch, seq)
       VALUES (?, ?, ?, ?, ?)
       ON CONFLICT(path, incarnation, producer_id) DO UPDATE SET
         epoch = excluded.epoch,
         seq = excluded.seq`,
      path,
      incarnation,
      decision.result.id,
      decision.nextState.epoch,
      decision.nextState.seq
    );
  }

  private writeProducerAppend(
    path: string,
    incarnation: StreamIncarnation,
    startOffset: Offset,
    append: PreparedAppendPayload,
    decision: ProducerAppendDecision,
    closed: boolean,
    retryMetadata: SqlAppendOptions["producerRetryMetadata"],
    submission: SqlAppendOptions["submission"]
  ): void {
    if (decision._tag !== "Accepted") {
      return;
    }

    const retryIdentity = normalizeProducerRetryIdentity(
      retryMetadata,
      submission
    );
    this.sql.exec(
      `INSERT INTO stream_producer_appends (path, incarnation, producer_id, epoch, seq, append_index, start_offset, end_offset, data_length, closed, retry_metadata, submission_id, attempt_id)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      path,
      incarnation,
      decision.result.id,
      decision.result.epoch,
      decision.result.seq,
      append.appendCount,
      startOffset,
      append.nextOffset,
      append.data.length,
      closed ? 1 : 0,
      retryIdentity.retryMetadata ?? null,
      retryIdentity.submissionId ?? null,
      retryIdentity.attemptId ?? null
    );
  }

  private assertProducerRetryMatches(
    path: string,
    producer: SqlAppendOptions["producer"],
    append: PreparedAppendPayload,
    closed: boolean,
    incarnation: StreamIncarnation,
    retryMetadata: SqlAppendOptions["producerRetryMetadata"],
    submission: SqlAppendOptions["submission"],
    requireContentMatch = true
  ): ProducerAppendReceiptOffsets {
    if (producer === undefined) {
      throw new StreamConflictError(
        `producer retry receipt is missing: ${path}`
      );
    }

    const rows = this.sql
      .exec(
        `SELECT append_index, start_offset, end_offset, data_length, closed, retry_metadata, submission_id, attempt_id
         FROM stream_producer_appends
         WHERE path = ? AND incarnation = ? AND producer_id = ? AND epoch = ? AND seq = ?`,
        path,
        incarnation,
        producer.id,
        producer.epoch,
        producer.seq
      )
      .toArray() as ProducerAppendRow[];
    const row = rows[0];
    if (row === undefined) {
      throw new StreamConflictError(
        `producer sequence has no stored append: ${path}`
      );
    }
    assertProducerRetryReceiptMatches(path, row, {
      closed,
      retryMetadata,
      submission,
      dataLength: append.data.length,
      requireContentMatch,
    });
    if (requireContentMatch && append.data.length > 0) {
      const matches = this.appendDataMatches(
        path,
        row.append_index,
        row.start_offset,
        row.end_offset,
        incarnation,
        append.data
      );
      if (!matches) {
        throw new StreamConflictError(
          `producer sequence has conflicting content: ${path}`
        );
      }
    }
    return {
      startOffset: row.start_offset,
      endOffset: row.end_offset,
      closed: Number(row.closed) === 1,
    };
  }

  private insertInitialChunks(
    path: string,
    incarnation: StreamIncarnation,
    data: Uint8Array,
    appendEndPositions: readonly number[],
    finalOffset: Offset
  ): void {
    for (const range of initialChunkRanges(
      path,
      data,
      appendEndPositions,
      this.maxChunkBytes,
      finalOffset
    )) {
      this.insertChunk(
        path,
        incarnation,
        range.appendIndex,
        range.chunkIndex,
        range.chunkCount,
        range.startPos,
        range.chunk,
        range.startOffset,
        range.endOffset
      );
    }
  }

  private readAppendEndPositions(
    path: string,
    incarnation: StreamIncarnation,
    endPos: number
  ): number[] {
    if (endPos === 0) {
      return [];
    }

    return (
      this.sql
        .exec(
          `SELECT end_pos
           FROM stream_chunks
           WHERE path = ? AND incarnation = ? AND chunk_index = chunk_count - 1 AND end_pos <= ?
           ORDER BY append_index`,
          path,
          incarnation,
          endPos
        )
        .toArray() as Array<{ end_pos: number }>
    ).map((row) => row.end_pos);
  }

  /**
   * writes one encoded append as bounded SQLite chunks.
   * NOTE: chunks are views over the encoded append so a maximum-size logical batch is not copied once per persisted chunk during the transaction.
   */
  private insertAppendChunks(
    path: string,
    incarnation: StreamIncarnation,
    startOffset: Offset,
    append: PreparedAppendPayload
  ): void {
    if (!append.appended) {
      return;
    }

    const appendIndex = append.appendCount;
    const basePos = offsetToBytePos(startOffset);
    const chunkCount = Math.ceil(append.data.length / this.maxChunkBytes);
    let chunkIndex = 0;
    let offset = 0;
    while (offset < append.data.length) {
      const nextOffset = Math.min(
        offset + this.maxChunkBytes,
        append.data.length
      );
      const chunk = append.data.subarray(offset, nextOffset);
      const startPos = basePos + offset;
      const endPos = basePos + nextOffset;
      this.insertChunk(
        path,
        incarnation,
        appendIndex,
        chunkIndex,
        chunkCount,
        startPos,
        chunk,
        offset === 0 ? startOffset : formatOffset(appendIndex, startPos),
        nextOffset === append.data.length
          ? append.nextOffset
          : formatOffset(appendIndex, endPos)
      );
      chunkIndex += 1;
      offset = nextOffset;
    }
  }

  private insertChunk(
    path: string,
    incarnation: StreamIncarnation,
    appendIndex: number,
    chunkIndex: number,
    chunkCount: number,
    startPos: number,
    data: Uint8Array,
    startOffset: Offset,
    endOffset: Offset
  ): void {
    this.assertChunkSize(data.length);
    try {
      this.sql.exec(
        `INSERT INTO stream_chunks (path, incarnation, append_index, chunk_index, chunk_count, start_pos, end_pos, start_offset, end_offset, data)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        path,
        incarnation,
        appendIndex,
        chunkIndex,
        chunkCount,
        startPos,
        startPos + data.length,
        startOffset,
        endOffset,
        data
      );
    } catch (error) {
      rethrowSqlPayloadTooLargeError(error, data.length);
    }
  }

  private readBytes(
    path: string,
    tailOffset: Offset,
    incarnation: StreamIncarnation
  ): Uint8Array {
    const messages = this.readAllMessages(
      path,
      initialOffset(),
      tailOffset,
      incarnation
    );
    const total = messages.reduce(
      (acc, message) => acc + message.data.length,
      0
    );
    const result = new Uint8Array(total);
    let offset = 0;
    for (const message of messages) {
      result.set(message.data, offset);
      offset += message.data.length;
    }
    return result;
  }

  /**
   * compares a retry with the stored append as SQLite yields each row.
   * NOTE: the cursor keeps peak memory bounded to the incoming append and one stored chunk while the shared comparator enforces chunk continuity.
   */
  private appendDataMatches(
    path: string,
    expectedAppendIndex: number,
    startOffset: Offset,
    endOffset: Offset,
    incarnation: StreamIncarnation,
    incoming: Uint8Array
  ): boolean {
    if (
      !Number.isSafeInteger(expectedAppendIndex) ||
      expectedAppendIndex <= 0 ||
      parseOffset(startOffset)?.seq !== expectedAppendIndex - 1 ||
      parseOffset(endOffset)?.seq !== expectedAppendIndex
    ) {
      throw new StreamConflictError(
        `producer retry receipt does not match its append index: ${path}`
      );
    }
    const chunks = this.sql.exec(
      `SELECT append_index, incarnation, chunk_index, chunk_count, start_pos, end_pos, start_offset, end_offset, data
       FROM stream_chunks
       WHERE path = ? AND incarnation = ? AND append_index = ?
       ORDER BY start_pos`,
      path,
      incarnation,
      expectedAppendIndex
    ) as SqlStorageCursor<ChunkRow>;
    return sqlAppendChunksEqual(
      path,
      expectedAppendIndex,
      startOffset,
      endOffset,
      incarnation,
      chunks,
      incoming
    );
  }

  private readForkSourceBytes(
    path: string,
    sourceTailOffset: Offset,
    forkOffset: Offset,
    contentType: string,
    forkSubOffset: number | undefined,
    incarnation: StreamIncarnation
  ): Uint8Array {
    const { byteOffset: forkPos, tailPos: sourceTailPos } = validateReadOffset(
      forkOffset,
      sourceTailOffset
    );
    if (sourceTailPos <= this.maxAppendBytes) {
      return this.readBytes(path, sourceTailOffset, incarnation);
    }
    if (forkPos > this.maxAppendBytes) {
      throw new PayloadTooLargeError(this.maxAppendBytes, forkPos);
    }
    if (!isJsonContentType(contentType) && forkSubOffset !== undefined) {
      const requestedBytes = forkPos + forkSubOffset;
      if (requestedBytes > this.maxAppendBytes) {
        throw new PayloadTooLargeError(this.maxAppendBytes, requestedBytes);
      }
    }
    return this.readPrefixBytes(
      path,
      Math.min(sourceTailPos, this.maxAppendBytes + 1),
      incarnation
    );
  }

  private rethrowTruncatedForkPayloadTooLarge(
    error: unknown,
    sourceTailOffset: Offset,
    forkSubOffset: number | undefined
  ): void {
    if (
      error instanceof InvalidOffsetError &&
      forkSubOffset !== undefined &&
      offsetToBytePos(sourceTailOffset) > this.maxAppendBytes
    ) {
      throw new PayloadTooLargeError(
        this.maxAppendBytes,
        this.maxAppendBytes + 1
      );
    }
  }

  private readPrefixBytes(
    path: string,
    endPos: number,
    incarnation: StreamIncarnation
  ): Uint8Array {
    const messages = this.readMessages(
      path,
      initialOffset(),
      endPos,
      false,
      incarnation
    ).messages;
    const total = messages.reduce(
      (acc, message) => acc + message.data.length,
      0
    );
    const result = new Uint8Array(total);
    let offset = 0;
    for (const message of messages) {
      result.set(message.data, offset);
      offset += message.data.length;
    }
    return result;
  }

  private readWindow(
    path: string,
    startOffset: Offset,
    tailOffset: Offset,
    contentType: string,
    incarnation: StreamIncarnation
  ): ReadWindow {
    const { byteOffset: startPos, tailPos } = validateReadOffset(
      startOffset,
      tailOffset
    );
    if (startPos === tailPos) {
      return { messages: [], nextOffset: tailOffset, upToDate: true };
    }

    const isJson = isJsonContentType(contentType);
    let windowEndPos = Math.min(startPos + this.maxReadBytes, tailPos);
    if (isJson && windowEndPos < tailPos) {
      windowEndPos = this.boundedJsonWindowEndPos(
        path,
        startPos,
        windowEndPos,
        incarnation
      );
    }
    const result = this.readMessages(
      path,
      startOffset,
      windowEndPos,
      isJson,
      incarnation,
      MAX_SQLITE_APPEND_GROUPS_PER_READ,
      true
    );
    if (result.messages.length === 0) {
      throw new StreamConflictError("stream chunk range is incomplete");
    }

    return {
      messages: result.messages,
      nextOffset:
        offsetToBytePos(result.nextOffset) === tailPos
          ? tailOffset
          : result.nextOffset,
      upToDate: offsetToBytePos(result.nextOffset) === tailPos,
    };
  }

  /**
   * keeps JSON reads aligned to complete logical appends.
   * NOTE: byte windows may cut binary streams anywhere, but JSON responses never wrap a partial object in `[...]`.
   */
  private boundedJsonWindowEndPos(
    path: string,
    startPos: number,
    proposedEndPos: number,
    incarnation: StreamIncarnation
  ): number {
    const rows = this.sql
      .exec(
        `SELECT append_index, chunk_index, chunk_count
         FROM stream_chunks
         WHERE path = ? AND incarnation = ?
           AND ((start_pos < ? AND end_pos > ?) OR (start_pos = ? AND chunk_index > 0))
         ORDER BY start_pos
         LIMIT 1`,
        path,
        incarnation,
        proposedEndPos,
        proposedEndPos,
        proposedEndPos
      )
      .toArray() as Array<{
      append_index: number;
      chunk_index: number;
      chunk_count: number;
    }>;
    const row = rows[0];
    if (row === undefined) {
      return proposedEndPos;
    }

    const startRows = this.sql
      .exec(
        "SELECT MIN(start_pos) AS start_pos FROM stream_chunks WHERE path = ? AND incarnation = ? AND append_index = ?",
        path,
        incarnation,
        row.append_index
      )
      .toArray() as Array<{ start_pos: number | null }>;
    const appendStartPos = startRows[0]?.start_pos;
    if (
      typeof appendStartPos !== "number" ||
      !Number.isSafeInteger(appendStartPos) ||
      appendStartPos <= startPos
    ) {
      throw new PayloadTooLargeError(
        this.maxReadBytes,
        proposedEndPos - startPos
      );
    }
    return appendStartPos;
  }

  private readAllMessages(
    path: string,
    startOffset: Offset,
    tailOffset: Offset,
    incarnation: StreamIncarnation
  ): StreamMessage[] {
    return this.readMessages(
      path,
      startOffset,
      offsetToBytePos(tailOffset),
      true,
      incarnation
    ).messages;
  }

  private readMessages(
    path: string,
    startOffset: Offset,
    endPos?: number,
    requireCompleteGroups = endPos === undefined,
    incarnation?: StreamIncarnation,
    maxAppendGroups?: number,
    allowIncompleteRange = false
  ): SqlChunkMessagesResult {
    if (incarnation === undefined) {
      throw new StreamConflictError(`stream incarnation is missing: ${path}`);
    }
    const startPos = offsetToBytePos(startOffset);
    const rows = this.readChunkRows(
      path,
      startPos,
      incarnation,
      endPos,
      maxAppendGroups
    );
    const result = readSqlChunkMessages(
      path,
      startOffset,
      incarnation,
      rows,
      endPos,
      requireCompleteGroups,
      allowIncompleteRange
    );
    rows.length = 0;
    return result;
  }

  private readChunkRows(
    path: string,
    startPos: number,
    incarnation: StreamIncarnation,
    endPos?: number,
    maxAppendGroups?: number
  ): ChunkRow[] {
    if (endPos === undefined) {
      return this.sql
        .exec(
          `SELECT append_index, incarnation, chunk_index, chunk_count, start_pos, end_pos, start_offset, end_offset, data
           FROM stream_chunks
           WHERE path = ? AND incarnation = ? AND end_pos > ?
           ORDER BY start_pos`,
          path,
          incarnation,
          startPos
        )
        .toArray() as ChunkRow[];
    }

    if (maxAppendGroups === undefined) {
      return this.sql
        .exec(
          `SELECT append_index, incarnation, chunk_index, chunk_count, start_pos, end_pos, start_offset, end_offset, data
           FROM stream_chunks
           WHERE path = ? AND incarnation = ? AND end_pos > ? AND start_pos < ?
           ORDER BY start_pos`,
          path,
          incarnation,
          startPos,
          endPos
        )
        .toArray() as ChunkRow[];
    }

    return this.sql
      .exec(
        `SELECT append_index, incarnation, chunk_index, chunk_count, start_pos, end_pos, start_offset, end_offset, data
         FROM stream_chunks
         WHERE path = ? AND incarnation = ? AND end_pos > ? AND start_pos < ?
         AND append_index IN (
           SELECT append_index
           FROM stream_chunks
           WHERE path = ? AND incarnation = ? AND end_pos > ? AND start_pos < ?
           GROUP BY append_index
           ORDER BY MIN(start_pos)
           LIMIT ?
         )
         ORDER BY start_pos`,
        path,
        incarnation,
        startPos,
        endPos,
        path,
        incarnation,
        startPos,
        endPos,
        maxAppendGroups
      )
      .toArray() as ChunkRow[];
  }

  /**
   * wakes parked readers after the append transaction commits.
   * NOTE: waiter delivery reads must not make an already committed append look like it failed.
   */
  private notifyWaitersAfterCommit(
    path: string,
    tailOffset: Offset,
    contentType: string,
    incarnation: StreamIncarnation,
    closed = false
  ): void {
    try {
      this.notifyWaiters(path, tailOffset, contentType, incarnation, closed);
    } catch {
      const waiters = this.waiters.get(path) ?? [];
      this.waiters.delete(path);
      Effect.runSync(
        Effect.forEach(waiters, (waiter) =>
          Deferred.succeed(waiter.deferred, {
            messages: [],
            timedOut: false,
            incarnation,
          })
        )
      );
    }
  }

  private notifyWaiters(
    path: string,
    tailOffset: Offset,
    contentType: string,
    incarnation: StreamIncarnation,
    closed = false
  ): void {
    const waiters = this.waiters.get(path) ?? [];
    this.waiters.set(path, []);

    for (const waiter of waiters) {
      if (this.settleStaleWaiter(waiter, incarnation)) {
        continue;
      }

      const window = this.readWaiterWindow(
        path,
        waiter,
        tailOffset,
        contentType,
        incarnation
      );
      if (window === undefined) {
        continue;
      }
      const closedInWindow = closed && window.upToDate;

      if (this.settleReadyWaiter(waiter, window, incarnation, closedInWindow)) {
        continue;
      }

      const pathWaiters = this.waiters.get(path) ?? [];
      pathWaiters.push(waiter);
      this.waiters.set(path, pathWaiters);
    }
  }

  private settleStaleWaiter(
    waiter: Waiter,
    incarnation: StreamIncarnation
  ): boolean {
    if (
      waiter.incarnation === undefined ||
      waiter.incarnation === incarnation
    ) {
      return false;
    }
    this.settleWaiterWithEmptyResult(waiter, incarnation);
    return true;
  }

  private readWaiterWindow(
    path: string,
    waiter: Waiter,
    tailOffset: Offset,
    contentType: string,
    incarnation: StreamIncarnation
  ): ReadWindow | undefined {
    try {
      return this.readWindow(
        path,
        waiter.offset,
        tailOffset,
        contentType,
        incarnation
      );
    } catch {
      this.settleWaiterWithEmptyResult(waiter, incarnation);
      return;
    }
  }

  private settleReadyWaiter(
    waiter: Waiter,
    window: ReadWindow,
    incarnation: StreamIncarnation,
    closed: boolean
  ): boolean {
    if (window.messages.length === 0 && !closed) {
      return false;
    }
    Effect.runSync(
      Deferred.succeed(waiter.deferred, {
        messages: window.messages,
        timedOut: false,
        incarnation,
        closed,
      })
    );
    return true;
  }

  private settleWaiterWithEmptyResult(
    waiter: Waiter,
    incarnation: StreamIncarnation
  ): void {
    Effect.runSync(
      Deferred.succeed(waiter.deferred, {
        messages: [],
        timedOut: false,
        incarnation,
      })
    );
  }

  private notifyDeleted(path: string): void {
    const waiters = this.waiters.get(path) ?? [];
    notifyDeletedWaiters(waiters);

    this.waiters.delete(path);
    this.streamCache.delete(path);
  }
}
/**
 * creates a sqlite store for canonical transcripts.
 */
export const createStrictSqliteStore = (
  storage: DurableObjectStorage,
  options?: StrictSqliteStoreOptions
): SqliteStore =>
  new SqliteStore(storage, {
    maxAppendBytes:
      options?.maxAppendBytes ?? DEFAULT_SQLITE_STRICT_MAX_APPEND_BYTES,
    ...options,
    requireProducerClaim: true,
  });
