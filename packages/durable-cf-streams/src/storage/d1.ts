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
  AppendPrecondition,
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
  type FoldCheckpointChunkRow,
  type FoldCheckpointRow,
  materializeFoldCheckpoint,
  prepareFoldCheckpointWrite,
  resolveFoldCheckpointStringLength,
} from "./fold-checkpoints.js";
import type { SqlStreamStore } from "./interface.js";
import {
  isSqlPayloadTooLargeError,
  rethrowSqlPayloadTooLargeError,
} from "./platform-errors.js";
import {
  readSqlAppendBatches,
  readSqlChunkMessages,
  type SqlChunkMessagesResult,
  type SqlChunkRow,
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
  type SqlStreamMutationGuard as StreamMutationGuard,
  sqlStreamMutationGuard as streamMutationGuard,
  sqlStreamMutationGuardValues as streamMutationGuardValues,
} from "./sql-stream-invariants.js";
import {
  notifyDeletedSqlWaiters as notifyDeletedWaiters,
  type SqlWaiter as Waiter,
} from "./sql-waiters.js";
import {
  SQL_STREAMS_FORMAT_VERSION,
  SQL_STREAMS_META_SCHEMA,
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

type AppendChunkMetadataRow = Omit<SqlChunkRow, "data"> & {
  readonly data_length: number;
};

/**
 * validates the complete immutable chunk range before an exact retry comparison.
 * NOTE: D1 reads metadata separately so equality checks never return stored BLOBs to the Worker isolate.
 */
const assertAppendChunkMetadata = (
  path: string,
  expectedAppendIndex: number,
  startOffset: Offset,
  endOffset: Offset,
  incarnation: StreamIncarnation,
  chunks: readonly AppendChunkMetadataRow[],
  incomingLength: number
): void => {
  const startPos = offsetToBytePos(startOffset);
  const endPos = offsetToBytePos(endOffset);
  const first = chunks[0];
  let expectedStart = startPos;
  for (const [index, chunk] of chunks.entries()) {
    if (
      chunk.incarnation !== incarnation ||
      chunk.append_index !== expectedAppendIndex ||
      chunk.chunk_index !== index ||
      chunk.chunk_count !== chunks.length ||
      chunk.start_pos !== expectedStart ||
      chunk.end_pos <= chunk.start_pos ||
      chunk.end_pos > endPos ||
      chunk.data_length !== chunk.end_pos - chunk.start_pos ||
      offsetToBytePos(chunk.start_offset) !== chunk.start_pos ||
      offsetToBytePos(chunk.end_offset) !== chunk.end_pos ||
      !hasExpectedAppendChunkOffsetSequence(chunk, expectedAppendIndex)
    ) {
      throw new StreamConflictError(
        `stream append range is incomplete: ${path}`
      );
    }
    expectedStart = chunk.end_pos;
  }
  if (
    first === undefined ||
    !Number.isSafeInteger(expectedAppendIndex) ||
    expectedAppendIndex <= 0 ||
    parseOffset(startOffset)?.seq !== expectedAppendIndex - 1 ||
    parseOffset(endOffset)?.seq !== expectedAppendIndex ||
    first.start_offset !== startOffset ||
    chunks.at(-1)?.end_offset !== endOffset ||
    expectedStart !== endPos ||
    incomingLength !== endPos - startPos
  ) {
    throw new StreamConflictError(`stream append range is incomplete: ${path}`);
  }
};

const hasExpectedAppendChunkOffsetSequence = (
  chunk: AppendChunkMetadataRow,
  appendIndex: number
): boolean => {
  const start = parseOffset(chunk.start_offset);
  const end = parseOffset(chunk.end_offset);
  const expectedStartSequence =
    chunk.chunk_index === 0 ? appendIndex - 1 : appendIndex;
  return (
    start !== null &&
    end !== null &&
    start.seq === expectedStartSequence &&
    end.seq === appendIndex
  );
};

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
  readonly forkedFrom?: string;
  readonly forkOffset?: Offset;
  readonly forkSubOffset?: number;
  readonly forkSource?: StreamRow;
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

type CommittedProducerRetry = {
  readonly retry: ProducerAppendReceiptOffsets;
  readonly producer: SqlAppendResult["producer"] | undefined;
};

type ReadWindow = {
  readonly messages: StreamMessage[];
  readonly nextOffset: Offset;
  readonly upToDate: boolean;
};

type AppendCommitGuard = {
  readonly incarnation: StreamIncarnation;
  readonly nextOffset: Offset;
  readonly appendCount: number;
  readonly closed: number;
  readonly producerId: string | null;
  readonly producerEpoch: number;
  readonly nextProducerSequence: number;
  readonly precondition?: AppendPrecondition;
};

type D1AppendPrecondition = Extract<
  AppendPrecondition,
  { readonly kind: "d1-exists" }
>;

const d1AppendPrecondition = (
  precondition: AppendPrecondition
): D1AppendPrecondition => {
  if (precondition.kind !== "d1-exists") {
    throw new StreamConflictError(
      "D1 append preconditions require a d1-exists predicate"
    );
  }
  if (precondition.existsSql.trim().length === 0) {
    throw new StreamConflictError(
      "D1 append precondition requires a non-empty SQL predicate"
    );
  }
  return precondition;
};

type HardDeletePlanStep =
  | {
      readonly type: "delete";
      readonly path: string;
      readonly row: StreamRow;
      readonly releasedParent:
        | {
            readonly path: string;
            readonly row: StreamRow;
          }
        | undefined;
    }
  | {
      readonly type: "release";
      readonly path: string;
      readonly row: StreamRow;
      readonly childCount: number;
      readonly childPath: string;
      readonly childRow: StreamRow;
    };

const D1_STREAMS_SCHEMA =
  "CREATE TABLE IF NOT EXISTS streams (path TEXT PRIMARY KEY, incarnation TEXT NOT NULL, identity_json TEXT, content_type TEXT NOT NULL, ttl_seconds INTEGER, expires_at TEXT, created_at INTEGER NOT NULL, last_accessed_at INTEGER, next_offset TEXT NOT NULL, last_seq TEXT, producer_id TEXT, producer_epoch INTEGER NOT NULL DEFAULT 0, next_producer_sequence INTEGER NOT NULL DEFAULT 0, append_count INTEGER NOT NULL DEFAULT 0, closed INTEGER NOT NULL DEFAULT 0, forked_from TEXT, fork_offset TEXT, fork_sub_offset INTEGER, child_count INTEGER NOT NULL DEFAULT 0, deleted INTEGER NOT NULL DEFAULT 0);";

/**
 * creates the stream metadata table used by `D1Store`.
 * NOTE: this is a breaking schema; unversioned SQL stores are rejected instead of migrated.
 */
const initializeD1StreamsSchema = async (db: D1Database): Promise<void> => {
  await db.exec(SQL_STREAMS_META_SCHEMA);
  const stored = await readD1FormatVersion(db);
  if (stored === null) {
    if (await hasExistingD1StreamsSchema(db)) {
      throw new Error(
        "Unsupported unversioned stream storage format; clear the old SQL stream tables before opening this breaking schema"
      );
    }
    await stampD1FormatVersion(db);
  } else {
    assertD1FormatVersion(stored);
  }
  await db.exec(D1_STREAMS_SCHEMA);
};

const readD1FormatVersion = async (db: D1Database): Promise<string | null> => {
  const row = await db
    .prepare("SELECT value FROM stream_meta WHERE key = 'format_version'")
    .first<{ value: string }>();
  return row === null ? null : String(row.value);
};

const assertD1FormatVersion = (stored: string): void => {
  if (stored !== SQL_STREAMS_FORMAT_VERSION) {
    throw new Error(
      `Unsupported stream storage format ${stored}; expected ${SQL_STREAMS_FORMAT_VERSION}`
    );
  }
};

const hasExistingD1StreamsSchema = async (db: D1Database): Promise<boolean> => {
  const existing = await db
    .prepare(
      "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('streams', 'stream_chunks', 'stream_producers') LIMIT 1"
    )
    .first<{ name: string }>();
  return existing !== null;
};

const stampD1FormatVersion = async (db: D1Database): Promise<void> => {
  await db
    .prepare(
      "INSERT OR IGNORE INTO stream_meta (key, value) VALUES ('format_version', ?)"
    )
    .bind(SQL_STREAMS_FORMAT_VERSION)
    .run();
  assertD1FormatVersion((await readD1FormatVersion(db)) ?? "");
};

export type D1StoreOptions = {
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
   * NOTE: `maxAppendBytes / maxChunkBytes` must stay near the default chunk count so one logical write cannot create an unbounded d1 batch.
   */
  readonly maxAppendBytes?: number;
  /**
   * max UTF-16 code units accepted for one fold checkpoint.
   * NOTE: this defaults to the canonical batch ceiling so the original string, bounded row slices, and D1 bindings remain inside the fixed Worker isolate memory limit.
   */
  readonly maxCheckpointStringLength?: number;
  /**
   * max chunk rows written by one fold-checkpoint batch.
   * NOTE: construction fails when `maxCheckpointStringLength` could exceed this bound.
   */
  readonly maxCheckpointChunks?: number;
  /**
   * require every append to use a stream-wide producer acquired through `acquireProducer` and the stream incarnation returned by the claim.
   * NOTE: enable this for canonical transcripts; per-producer idempotency without a claim stays available only for generic stream use.
   */
  readonly requireProducerClaim?: boolean;
};

export type StrictD1StoreOptions = Omit<D1StoreOptions, "requireProducerClaim">;

export const DEFAULT_D1_MAX_CHUNK_BYTES = 512 * 1024;
export const DEFAULT_D1_MAX_READ_BYTES = DEFAULT_D1_MAX_CHUNK_BYTES;
/**
 * default ceiling for one put, fork result, or append before it reaches SQL.
 * NOTE: this mirrors the 12 MiB batch ceiling used upstream; larger tool or message output belongs upstream of persistence.
 */
export const DEFAULT_D1_MAX_APPEND_BYTES = 12 * 1024 * 1024;
/**
 * encoded-byte ceiling for strict transcript appends.
 * NOTE: three encoded bytes per serialized string unit keeps the 12 MiB string ceiling within the D1 spill envelope, including non-ascii records.
 */
export const DEFAULT_D1_STRICT_MAX_APPEND_BYTES =
  CONVERSATION_MAX_ENCODED_BATCH_BYTES;
export const DEFAULT_D1_MAX_CHECKPOINT_STRING_LENGTH =
  CONVERSATION_MAX_BATCH_STRING_LENGTH;
export const DEFAULT_D1_MAX_CHECKPOINT_CHUNKS = Math.ceil(
  DEFAULT_D1_MAX_CHECKPOINT_STRING_LENGTH / FOLD_CHECKPOINT_CHUNK_LENGTH
);
const MAX_D1_CHUNKS_PER_WRITE = Math.ceil(
  DEFAULT_D1_STRICT_MAX_APPEND_BYTES / DEFAULT_D1_MAX_CHUNK_BYTES
);
const MAX_D1_APPEND_GROUPS_PER_READ = 1024;

const resolvePositiveSafeInteger = (name: string, value: number): number => {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new RangeError(`${name} must be a positive safe integer`);
  }
  return value;
};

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

const changedRows = (result: D1Result<unknown> | undefined): number =>
  typeof result?.meta?.changes === "number" ? result.meta.changes : 0;

const assertAppendCommitChangedOneRow = (
  path: string,
  result: D1Result<unknown> | undefined
): void => {
  if (changedRows(result) !== 1) {
    throw new StreamConflictError(
      `stream changed before append committed: ${path}`
    );
  }
};

const assertMutationChangedOneRow = (
  action: string,
  path: string,
  result: D1Result<unknown> | undefined
): void => {
  if (changedRows(result) !== 1) {
    throw new StreamConflictError(`stream changed before ${action}: ${path}`);
  }
};

const guardedStreamWhere = SQL_STREAM_MUTATION_GUARD_WHERE;
const foldCheckpointSql = createFoldCheckpointSql(guardedStreamWhere);
/**
 * reads checkpoint metadata and chunks from one D1 snapshot.
 * NOTE: separate awaited reads can splice metadata from one last-write-wins checkpoint with chunks from a concurrent replacement that reuses the same checkpoint identity.
 */
const D1_FOLD_CHECKPOINT_SELECT_SQL = `SELECT checkpoint.head_offset, checkpoint.incarnation,
  checkpoint.format_version, checkpoint.data, checkpoint.chunk_count,
  chunk.chunk_index, chunk.data AS chunk_data
  FROM stream_fold_checkpoints AS checkpoint
  INNER JOIN streams AS stream ON stream.path = checkpoint.path AND stream.incarnation = checkpoint.incarnation
  LEFT JOIN stream_fold_checkpoint_chunks AS chunk
    ON chunk.path = checkpoint.path
    AND chunk.head_offset = checkpoint.head_offset
    AND chunk.incarnation = checkpoint.incarnation
    AND chunk.format_version = checkpoint.format_version
  WHERE checkpoint.path = ? AND stream.deleted = 0
  ORDER BY chunk.chunk_index`;

const guardedAppendWhere =
  "path = ? AND incarnation = ? AND next_offset = ? AND append_count = ? AND closed = ? AND deleted = 0 AND producer_id IS ? AND producer_epoch = ? AND next_producer_sequence = ?";

const bindStreamMutationGuard = (
  statement: D1PreparedStatement,
  path: string,
  guard: StreamMutationGuard
): D1PreparedStatement =>
  statement.bind(...streamMutationGuardValues(path, guard));

const appendCommitGuard = (
  row: StreamRow,
  precondition: AppendPrecondition | undefined
): AppendCommitGuard => ({
  incarnation: row.incarnation,
  nextOffset: row.next_offset,
  appendCount: row.append_count,
  closed: row.closed,
  producerId: row.producer_id,
  producerEpoch: row.producer_epoch,
  nextProducerSequence: row.next_producer_sequence,
  precondition,
});

const appendCommitGuardWhere = (guard: AppendCommitGuard): string => {
  if (guard.precondition === undefined) {
    return guardedAppendWhere;
  }
  const precondition = d1AppendPrecondition(guard.precondition);
  return `${guardedAppendWhere} AND EXISTS (${precondition.existsSql})`;
};

const appendCommitGuardValues = (
  path: string,
  guard: AppendCommitGuard
): readonly unknown[] => [
  path,
  guard.incarnation,
  guard.nextOffset,
  guard.appendCount,
  guard.closed,
  guard.producerId,
  guard.producerEpoch,
  guard.nextProducerSequence,
  ...(guard.precondition?.kind === "d1-exists"
    ? (guard.precondition.bindings ?? [])
    : []),
];

/**
 * d1 store backed by stream metadata rows, keyed producer state rows, and bounded append chunks.
 * NOTE: producer idempotency state lives in `stream_producers`, keeping the stream metadata row bounded.
 * NOTE: one append may spill into multiple bounded chunk rows while keeping one logical append index.
 * NOTE: write mutations compare the stream metadata row they read with the row they commit so misuse outside one serialized owner fails instead of racing silently.
 */
export class D1Store implements SqlStreamStore {
  private readonly db: D1Database;
  private readonly maxChunkBytes: number;
  private readonly maxReadBytes: number;
  private readonly maxAppendBytes: number;
  private readonly maxCheckpointStringLength: number;
  private readonly maxCheckpointChunks: number;
  readonly producerClaimsRequired: boolean;
  private readonly waiters = new Map<string, Waiter[]>();
  private readonly streamCache = new Map<string, { contentType: string }>();

  private static chunkSchema =
    "CREATE TABLE IF NOT EXISTS stream_chunks (path TEXT NOT NULL, incarnation TEXT NOT NULL, append_index INTEGER NOT NULL, chunk_index INTEGER NOT NULL CHECK (chunk_index >= 0), chunk_count INTEGER NOT NULL CHECK (chunk_count > 0), start_pos INTEGER NOT NULL, end_pos INTEGER NOT NULL, start_offset TEXT NOT NULL, end_offset TEXT NOT NULL, data BLOB NOT NULL, PRIMARY KEY (path, incarnation, start_pos));";

  private static chunksByEndIndex =
    "CREATE INDEX IF NOT EXISTS stream_chunks_by_end ON stream_chunks(path, incarnation, end_pos);";

  private static chunksByAppendIndex =
    "CREATE INDEX IF NOT EXISTS stream_chunks_by_append ON stream_chunks(path, incarnation, append_index, chunk_index);";

  private static producerSchema =
    "CREATE TABLE IF NOT EXISTS stream_producers (path TEXT NOT NULL, incarnation TEXT NOT NULL, producer_id TEXT NOT NULL, epoch INTEGER NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY (path, incarnation, producer_id));";

  private static producerAppendSchema =
    "CREATE TABLE IF NOT EXISTS stream_producer_appends (path TEXT NOT NULL, incarnation TEXT NOT NULL, producer_id TEXT NOT NULL, epoch INTEGER NOT NULL, seq INTEGER NOT NULL, append_index INTEGER NOT NULL, start_offset TEXT NOT NULL, end_offset TEXT NOT NULL, data_length INTEGER NOT NULL, closed INTEGER NOT NULL DEFAULT 0, retry_metadata TEXT, submission_id TEXT, attempt_id TEXT, PRIMARY KEY (path, incarnation, producer_id, epoch, seq));";

  private static foldCheckpointSchema =
    "CREATE TABLE IF NOT EXISTS stream_fold_checkpoints (path TEXT PRIMARY KEY, head_offset TEXT NOT NULL, incarnation TEXT NOT NULL, format_version INTEGER NOT NULL, data TEXT, chunk_count INTEGER CHECK (chunk_count IS NULL OR chunk_count > 0));";

  private static foldCheckpointChunkSchema =
    "CREATE TABLE IF NOT EXISTS stream_fold_checkpoint_chunks (path TEXT NOT NULL, head_offset TEXT NOT NULL, incarnation TEXT NOT NULL, format_version INTEGER NOT NULL, chunk_index INTEGER NOT NULL CHECK (chunk_index >= 0), data TEXT NOT NULL, PRIMARY KEY (path, head_offset, incarnation, format_version, chunk_index));";

  private static formatVersionSchema =
    "CREATE TABLE IF NOT EXISTS __durable_cf_streams_schema_guard " +
    "(value INTEGER NOT NULL CHECK(value = 0)); " +
    "INSERT INTO __durable_cf_streams_schema_guard(value) " +
    "SELECT 1 WHERE EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name IN " +
    "('streams', 'stream_chunks', 'stream_producers')) " +
    "AND NOT EXISTS (SELECT 1 FROM stream_meta WHERE key = 'format_version'); " +
    "INSERT INTO __durable_cf_streams_schema_guard(value) " +
    "SELECT 1 WHERE EXISTS (SELECT 1 FROM stream_meta WHERE key = 'format_version' " +
    "AND value <> '" +
    SQL_STREAMS_FORMAT_VERSION +
    "'); " +
    "DROP TABLE __durable_cf_streams_schema_guard; " +
    "INSERT OR IGNORE INTO stream_meta (key, value) " +
    "SELECT 'format_version', '" +
    SQL_STREAMS_FORMAT_VERSION +
    "' WHERE NOT EXISTS (" +
    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name IN " +
    "('streams', 'stream_chunks', 'stream_producers')" +
    ");";

  static schema = `${SQL_STREAMS_META_SCHEMA}
${D1Store.formatVersionSchema}
${D1_STREAMS_SCHEMA}
${D1Store.chunkSchema}
${D1Store.chunksByEndIndex}
${D1Store.chunksByAppendIndex}
${D1Store.producerSchema}
${D1Store.producerAppendSchema}
${D1Store.foldCheckpointSchema}
${D1Store.foldCheckpointChunkSchema}`;

  constructor(db: D1Database, options?: D1StoreOptions) {
    this.db = db;
    this.maxChunkBytes = resolveMaxSqlBytes(
      "maxChunkBytes",
      options?.maxChunkBytes ?? DEFAULT_D1_MAX_CHUNK_BYTES
    );
    this.maxReadBytes = resolveMaxSqlBytes(
      "maxReadBytes",
      options?.maxReadBytes ?? DEFAULT_D1_MAX_READ_BYTES
    );
    this.maxAppendBytes = resolveMaxLogicalBytes(
      "maxAppendBytes",
      options?.maxAppendBytes ?? DEFAULT_D1_MAX_APPEND_BYTES,
      this.maxChunkBytes,
      MAX_D1_CHUNKS_PER_WRITE
    );
    this.maxCheckpointChunks = resolvePositiveSafeInteger(
      "maxCheckpointChunks",
      options?.maxCheckpointChunks ?? DEFAULT_D1_MAX_CHECKPOINT_CHUNKS
    );
    this.maxCheckpointStringLength = resolveFoldCheckpointStringLength(
      "maxCheckpointStringLength",
      options?.maxCheckpointStringLength ??
        DEFAULT_D1_MAX_CHECKPOINT_STRING_LENGTH,
      this.maxCheckpointChunks
    );
    this.producerClaimsRequired = options?.requireProducerClaim === true;
  }

  async initialize(): Promise<void> {
    await initializeD1StreamsSchema(this.db);
    await this.db.exec(D1Store.chunkSchema);
    await this.db.exec(D1Store.chunksByEndIndex);
    await this.db.exec(D1Store.chunksByAppendIndex);
    await this.db.exec(D1Store.producerSchema);
    await this.db.exec(D1Store.producerAppendSchema);
    await this.db.exec(D1Store.foldCheckpointSchema);
    await this.db.exec(D1Store.foldCheckpointChunkSchema);
  }

  /**
   * renews TTL without acting as a write fence.
   * NOTE: reads may race appends; a freshness touch that loses that race must not fail an otherwise valid read.
   */
  private async touchStream(path: string, row: StreamRow): Promise<StreamRow> {
    if (row.ttl_seconds === null) {
      return row;
    }

    const lastAccessedAt = Date.now();
    await this.db
      .prepare(
        "UPDATE streams SET last_accessed_at = ? WHERE path = ? AND incarnation = ? AND deleted = ?"
      )
      .bind(lastAccessedAt, path, row.incarnation, row.deleted)
      .run();
    return { ...row, last_accessed_at: lastAccessedAt };
  }

  private nextLastAccessedAt(row: StreamRow): number | null {
    return row.ttl_seconds === null ? row.last_accessed_at : Date.now();
  }

  private async expireStream(
    path: string,
    row: StreamRow
  ): Promise<StreamRow | null> {
    if (row.child_count > 0) {
      const result = await bindStreamMutationGuard(
        this.db.prepare(
          `UPDATE streams SET deleted = 1 WHERE ${guardedStreamWhere}`
        ),
        path,
        streamMutationGuard(row)
      ).run();
      assertMutationChangedOneRow("expire committed", path, result);
      this.notifyDeleted(path);
      return { ...row, deleted: 1 };
    }

    await this.hardDelete(path, row);
    return null;
  }

  private async hardDelete(path: string, row: StreamRow): Promise<void> {
    const plan = await this.collectHardDeletePlan(path, row, []);
    const statements = plan.flatMap((step) =>
      step.type === "delete"
        ? this.hardDeleteStatements(step.path, step.row, step.releasedParent)
        : [
            this.parentReleaseStatement(
              step.path,
              step.row,
              step.childCount,
              step.childPath,
              step.childRow
            ),
          ]
    );
    const results = await this.db.batch(statements);
    let resultIndex = 0;
    const deletedPaths: string[] = [];
    for (const step of plan) {
      if (step.type === "delete") {
        assertMutationChangedOneRow(
          "delete committed",
          step.path,
          results[resultIndex + 5]
        );
        deletedPaths.push(step.path);
        resultIndex += 6;
        continue;
      }

      assertMutationChangedOneRow(
        "parent release committed",
        step.path,
        results[resultIndex]
      );
      resultIndex += 1;
    }

    for (const deletedPath of deletedPaths) {
      this.notifyDeleted(deletedPath);
    }
  }

  private async collectHardDeletePlan(
    path: string,
    row: StreamRow,
    plan: HardDeletePlanStep[]
  ): Promise<HardDeletePlanStep[]> {
    let releasedParent:
      | {
          readonly path: string;
          readonly row: StreamRow;
        }
      | undefined;
    if (row.forked_from === null) {
      plan.push({ type: "delete", path, row, releasedParent });
      return plan;
    }

    const parent = await this.db
      .prepare("SELECT * FROM streams WHERE path = ?")
      .bind(row.forked_from)
      .first<StreamRow>();
    if (parent === null) {
      plan.push({ type: "delete", path, row, releasedParent });
      return plan;
    }

    const childCount = Math.max(0, parent.child_count - 1);
    releasedParent = {
      path: row.forked_from,
      row: { ...parent, child_count: childCount },
    };
    plan.push({
      type: "release",
      path: row.forked_from,
      row: parent,
      childCount,
      childPath: path,
      childRow: row,
    });
    plan.push({ type: "delete", path, row, releasedParent });
    if (parent.deleted === 1 && childCount === 0) {
      await this.collectHardDeletePlan(
        row.forked_from,
        releasedParent.row,
        plan
      );
    }

    return plan;
  }

  private hardDeleteStatements(
    path: string,
    row: StreamRow,
    releasedParent:
      | {
          readonly path: string;
          readonly row: StreamRow;
        }
      | undefined
  ): D1PreparedStatement[] {
    const guard = streamMutationGuard(row);
    const guardValues = streamMutationGuardValues(path, guard);
    const parentClause =
      releasedParent === undefined
        ? ""
        : ` AND EXISTS (SELECT 1 FROM streams WHERE ${guardedStreamWhere})`;
    const parentValues =
      releasedParent === undefined
        ? []
        : streamMutationGuardValues(
            releasedParent.path,
            streamMutationGuard(releasedParent.row)
          );
    return [
      this.db
        .prepare(
          `DELETE FROM stream_producers
           WHERE path = ? AND incarnation = ?
           AND EXISTS (SELECT 1 FROM streams WHERE ${guardedStreamWhere})${parentClause}`
        )
        .bind(path, row.incarnation, ...guardValues, ...parentValues),
      this.db
        .prepare(
          `DELETE FROM stream_producer_appends
           WHERE path = ? AND incarnation = ?
           AND EXISTS (SELECT 1 FROM streams WHERE ${guardedStreamWhere})${parentClause}`
        )
        .bind(path, row.incarnation, ...guardValues, ...parentValues),
      this.db
        .prepare(
          `DELETE FROM stream_chunks
           WHERE path = ? AND incarnation = ?
           AND EXISTS (SELECT 1 FROM streams WHERE ${guardedStreamWhere})${parentClause}`
        )
        .bind(path, row.incarnation, ...guardValues, ...parentValues),
      this.db
        .prepare(
          `DELETE FROM stream_fold_checkpoint_chunks
           WHERE path = ? AND incarnation = ?
           AND EXISTS (SELECT 1 FROM streams WHERE ${guardedStreamWhere})${parentClause}`
        )
        .bind(path, row.incarnation, ...guardValues, ...parentValues),
      this.db
        .prepare(
          `DELETE FROM stream_fold_checkpoints
           WHERE path = ? AND incarnation = ?
           AND EXISTS (SELECT 1 FROM streams WHERE ${guardedStreamWhere})${parentClause}`
        )
        .bind(path, row.incarnation, ...guardValues, ...parentValues),
      this.db
        .prepare(
          `DELETE FROM streams WHERE ${guardedStreamWhere}${parentClause}`
        )
        .bind(...guardValues, ...parentValues),
    ];
  }

  private parentReleaseStatement(
    path: string,
    row: StreamRow,
    childCount: number,
    childPath: string,
    childRow: StreamRow
  ): D1PreparedStatement {
    return this.db
      .prepare(
        `UPDATE streams SET child_count = ? WHERE ${guardedStreamWhere} AND EXISTS (SELECT 1 FROM streams WHERE ${guardedStreamWhere})`
      )
      .bind(
        childCount,
        ...streamMutationGuardValues(path, streamMutationGuard(row)),
        ...streamMutationGuardValues(childPath, streamMutationGuard(childRow))
      );
  }

  private async getStreamRow(path: string): Promise<StreamRow | null> {
    const row = await this.db
      .prepare("SELECT * FROM streams WHERE path = ?")
      .bind(path)
      .first<StreamRow>();

    if (!row) {
      return null;
    }

    if (isRowExpired(row)) {
      return await this.expireStream(path, row);
    }

    this.streamCache.set(path, { contentType: row.content_type });
    return row;
  }

  private async prepareCreate(options: SqlPutOptions): Promise<PreparedCreate> {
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

    return await this.prepareForkCreate(options, options.forkedFrom);
  }

  /**
   * copy a fork prefix into the child stream.
   * NOTE: linked parent chunks would save space, but v1 keeps delete and fork lifetime local by giving the child its own bytes.
   */
  private async prepareForkCreate(
    options: SqlPutOptions,
    sourcePath: string
  ): Promise<PreparedCreate> {
    const source = await this.getStreamRow(sourcePath);
    if (!source) {
      throw new StreamNotFoundError(sourcePath);
    }
    if (source.deleted === 1) {
      throw new StreamConflictError("fork source is gone");
    }
    validateAppendContentType(source.content_type, options.contentType);

    const forkOffset = options.forkOffset ?? source.next_offset;
    const forkSubOffset = normalizeForkSubOffset(options.forkSubOffset);
    const sourceData = await this.readForkSourceBytes(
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
    const appendEndPositions = await this.readAppendEndPositions(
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
      forkedFrom: sourcePath,
      forkOffset,
      forkSubOffset,
      forkSource: source,
      streamIdentityJson: options.streamIdentityJson,
    };
  }

  private async idempotentCreateResult(
    existing: StreamRow,
    options: SqlPutOptions
  ): Promise<SqlPutResult> {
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
      await this.assertIdempotentCreateData(existing, options);
    }

    return {
      created: false,
      incarnation: existing.incarnation,
      nextOffset: existing.next_offset,
      contentType: existing.content_type,
      closed: existing.closed === 1,
    };
  }

  private async assertIdempotentCreateData(
    existing: StreamRow,
    options: SqlPutOptions
  ): Promise<void> {
    const requested = await this.prepareCreate(options);
    if (offsetToBytePos(existing.next_offset) > this.maxAppendBytes) {
      throw new StreamConflictError(
        `stream create payload conflicts: ${existing.path}`
      );
    }
    const stored = await this.readBytes(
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

  async put(path: string, options: SqlPutOptions): Promise<SqlPutResult> {
    assertStrictSqlCreate(path, this.producerClaimsRequired, options);
    const existing = await this.getStreamRow(path);

    if (existing) {
      assertStreamIncarnation(
        path,
        existing.incarnation,
        options.expectedIncarnation
      );
      return await this.idempotentCreateResult(existing, options);
    }

    if (options.expectedIncarnation !== undefined) {
      throw new StreamConflictError(`stream incarnation is stale: ${path}`);
    }

    const prepared = await this.prepareCreate(options);
    const now = Date.now();
    const childGuard: StreamMutationGuard = {
      incarnation: prepared.incarnation,
      nextOffset: prepared.nextOffset,
      appendCount: prepared.appendCount,
      closed: prepared.closed ? 1 : 0,
      childCount: 0,
      deleted: 0,
      producerId: null,
      producerEpoch: 0,
      nextProducerSequence: 0,
    };
    const statements = [
      ...this.putStreamStatements(path, prepared, now),
      ...this.initialChunkStatements(
        path,
        prepared.data,
        prepared.appendEndPositions,
        prepared.nextOffset,
        childGuard
      ),
    ];

    try {
      const results = await this.db.batch(statements);
      this.assertPutBatchResults(path, prepared, results);
    } catch (error) {
      if (isSqlPayloadTooLargeError(error)) {
        rethrowSqlPayloadTooLargeError(
          error,
          Math.min(prepared.data.length, this.maxChunkBytes)
        );
      }
      const existingAfterRace = await this.getStreamRow(path);
      if (existingAfterRace) {
        return await this.idempotentCreateResult(existingAfterRace, options);
      }
      throw error;
    }

    this.streamCache.set(path, { contentType: prepared.contentType });
    return {
      created: true,
      incarnation: prepared.incarnation,
      nextOffset: prepared.nextOffset,
      contentType: prepared.contentType,
      closed: prepared.closed,
    };
  }

  private putStreamStatements(
    path: string,
    prepared: PreparedCreate,
    now: number
  ): D1PreparedStatement[] {
    if (
      prepared.forkSource === undefined ||
      prepared.forkedFrom === undefined
    ) {
      return [this.streamInsertStatement(path, prepared, now)];
    }

    const forkGuard = streamMutationGuard(prepared.forkSource);
    return [
      this.db
        .prepare(
          `UPDATE streams SET child_count = child_count + 1 WHERE ${guardedStreamWhere}`
        )
        .bind(...streamMutationGuardValues(prepared.forkedFrom, forkGuard)),
      this.guardedStreamInsertStatement(
        path,
        prepared,
        now,
        prepared.forkedFrom,
        {
          ...forkGuard,
          childCount: forkGuard.childCount + 1,
        }
      ),
    ];
  }

  private assertPutBatchResults(
    path: string,
    prepared: PreparedCreate,
    results: D1Result<unknown>[]
  ): void {
    if (
      prepared.forkSource === undefined ||
      prepared.forkedFrom === undefined
    ) {
      assertMutationChangedOneRow("create committed", path, results[0]);
      this.assertInitialChunkBatchResults(path, prepared, results, 1);
      return;
    }

    assertMutationChangedOneRow(
      "fork parent update committed",
      prepared.forkedFrom,
      results[0]
    );
    assertMutationChangedOneRow(
      "fork child create committed",
      path,
      results[1]
    );
    this.assertInitialChunkBatchResults(path, prepared, results, 2);
  }

  private assertInitialChunkBatchResults(
    path: string,
    prepared: PreparedCreate,
    results: D1Result<unknown>[],
    startIndex: number
  ): void {
    const expectedChunks =
      prepared.data.length === 0
        ? 0
        : Math.ceil(prepared.data.length / this.maxChunkBytes);
    for (let index = 0; index < expectedChunks; index += 1) {
      assertMutationChangedOneRow(
        "initial chunk committed",
        path,
        results[startIndex + index]
      );
    }
  }

  async append(
    path: string,
    data: Uint8Array,
    options?: SqlAppendOptions
  ): Promise<SqlAppendResult> {
    const stream = await this.getStreamRow(path);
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

    const producerDecision = await this.evaluateProducerDecision(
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
    const duplicateResult = await this.duplicateAppendResult(
      path,
      stream,
      append,
      shouldClose,
      producerDecision,
      options
    );
    if (duplicateResult !== undefined) {
      return duplicateResult;
    }

    const closedResult = await this.closedAppendResult(
      path,
      stream,
      data,
      append,
      shouldClose,
      producerDecision,
      options
    );
    if (closedResult !== undefined) {
      return closedResult;
    }
    validateAppendSeq(stream.last_seq ?? undefined, options?.seq);

    const committedRetry = await this.commitAppend(
      path,
      stream,
      append,
      shouldClose,
      producerDecision,
      options
    );
    if (committedRetry !== undefined) {
      return {
        incarnation: stream.incarnation,
        offset: committedRetry.retry.startOffset,
        nextOffset: committedRetry.retry.endOffset,
        producer: committedRetry.producer,
        closed: committedRetry.retry.closed,
        appended: false,
      };
    }

    await this.notifyWaitersAfterCommit(
      path,
      append.nextOffset,
      stream.content_type,
      stream.incarnation,
      shouldClose
    );

    return appendResultWithOffset(
      stream.incarnation,
      stream.next_offset,
      append.nextOffset,
      shouldClose,
      append.appended,
      producerDecision
    );
  }

  private async duplicateAppendResult(
    path: string,
    stream: StreamRow,
    append: PreparedAppendPayload,
    shouldClose: boolean,
    producerDecision: ProducerAppendDecision,
    options: SqlAppendOptions | undefined
  ): Promise<SqlAppendResult | undefined> {
    if (producerDecision._tag !== "Duplicate") {
      return;
    }
    const retry = await this.assertProducerRetryMatches(
      path,
      options?.producer,
      append,
      shouldClose,
      stream.incarnation,
      options?.producerRetryMetadata,
      options?.submission,
      this.producerClaimsRequired || stream.closed !== 1
    );
    await this.touchStream(path, stream);
    return {
      incarnation: stream.incarnation,
      offset: retry.startOffset,
      nextOffset: retry.endOffset,
      producer: producerDecision.result,
      closed: retry.closed,
      appended: false,
    };
  }

  private async closedAppendResult(
    path: string,
    stream: StreamRow,
    data: Uint8Array,
    append: PreparedAppendPayload,
    shouldClose: boolean,
    producerDecision: ProducerAppendDecision,
    options: SqlAppendOptions | undefined
  ): Promise<SqlAppendResult | undefined> {
    if (stream.closed !== 1) {
      return;
    }
    if (options?.producer !== undefined) {
      const retry = await this.closedProducerRetry(
        path,
        stream,
        append,
        shouldClose,
        options
      );
      await this.touchStream(path, stream);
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
      await this.touchStream(path, stream);
    }
    return result;
  }

  private async closedProducerRetry(
    path: string,
    stream: StreamRow,
    append: PreparedAppendPayload,
    shouldClose: boolean,
    options: SqlAppendOptions
  ): Promise<ProducerAppendReceiptOffsets> {
    try {
      return await this.assertProducerRetryMatches(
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

  private async commitAppend(
    path: string,
    stream: StreamRow,
    append: PreparedAppendPayload,
    shouldClose: boolean,
    producerDecision: ProducerAppendDecision,
    options: SqlAppendOptions | undefined
  ): Promise<CommittedProducerRetry | undefined> {
    const statements = this.appendStatements(
      path,
      stream,
      append,
      producerDecision,
      options?.seq ?? stream.last_seq,
      shouldClose,
      this.nextLastAccessedAt(stream),
      options
    );
    try {
      const results = await this.db.batch(statements);
      assertAppendCommitChangedOneRow(path, results.at(-1));
      return;
    } catch (error) {
      return await this.committedProducerRetryAfterConflict(
        path,
        stream,
        append,
        shouldClose,
        options,
        error
      );
    }
  }

  private async committedProducerRetryAfterConflict(
    path: string,
    stream: StreamRow,
    append: PreparedAppendPayload,
    shouldClose: boolean,
    options: SqlAppendOptions | undefined,
    error: unknown
  ): Promise<CommittedProducerRetry> {
    if (
      !(error instanceof StreamConflictError) ||
      options?.producer === undefined
    ) {
      rethrowSqlPayloadTooLargeError(error, append.data.length);
      throw error;
    }
    const latest = await this.getStreamRow(path);
    if (latest === null) {
      throw new StreamNotFoundError(path);
    }
    assertStreamLive(path, { deleted: latest.deleted === 1 });
    assertStreamIncarnation(path, latest.incarnation, stream.incarnation);
    this.assertProducerClaimReady(path, latest);
    const retryDecision = await this.evaluateProducerDecision(
      latest,
      options.producer
    );
    if (retryDecision._tag !== "Duplicate") {
      throw error;
    }
    return {
      retry: await this.assertProducerRetryMatches(
        path,
        options.producer,
        append,
        shouldClose,
        stream.incarnation,
        options.producerRetryMetadata,
        options.submission,
        this.producerClaimsRequired || latest.closed !== 1
      ),
      producer: retryDecision.result,
    };
  }

  async acquireProducer(
    path: string,
    producerId: string
  ): Promise<ProducerClaim> {
    if (producerId.length === 0) {
      throw new InvalidProducerError("Producer-Id must not be empty");
    }

    const stream = await this.getStreamRow(path);
    if (!stream) {
      throw new StreamNotFoundError(path);
    }
    assertStreamLive(path, { deleted: stream.deleted === 1 });

    const claim = await this.db
      .prepare(
        `UPDATE streams
         SET producer_id = ?, producer_epoch = producer_epoch + 1, next_producer_sequence = 0
         WHERE path = ? AND deleted = 0
         RETURNING producer_epoch, next_offset, incarnation`
      )
      .bind(producerId, path)
      .first<{
        readonly producer_epoch: number;
        readonly next_offset: Offset;
        readonly incarnation: StreamIncarnation;
      }>();
    if (claim === null) {
      const latest = await this.getStreamRow(path);
      if (latest === null) {
        throw new StreamNotFoundError(path);
      }
      assertStreamLive(path, { deleted: latest.deleted === 1 });
      throw new StreamConflictError(`producer claim conflicted: ${path}`);
    }

    return {
      id: producerId,
      epoch: claim.producer_epoch,
      nextSeq: 0,
      incarnation: claim.incarnation,
      nextOffset: claim.next_offset,
    };
  }

  async putFoldCheckpoint(
    path: string,
    checkpoint: FoldCheckpoint
  ): Promise<void> {
    const stream = await this.getStreamRow(path);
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
    // NOTE: reject before constructing statements so one accepted checkpoint cannot turn into an unbounded D1 batch.
    if (prepared.chunks.length > this.maxCheckpointChunks) {
      throw new RangeError(
        `fold checkpoint requires ${prepared.chunks.length} chunks; maxCheckpointChunks is ${this.maxCheckpointChunks}`
      );
    }

    const guard = streamMutationGuard(stream);
    const guardValues = streamMutationGuardValues(path, guard);
    const statements: D1PreparedStatement[] = [
      this.db
        .prepare(foldCheckpointSql.deleteChunks)
        .bind(path, ...guardValues),
    ];
    for (const [index, chunk] of prepared.chunks.entries()) {
      statements.push(
        this.db
          .prepare(foldCheckpointSql.insertChunk)
          .bind(
            path,
            checkpoint.offset,
            checkpoint.incarnation,
            checkpoint.formatVersion,
            index,
            chunk,
            ...guardValues
          )
      );
    }
    statements.push(
      this.db
        .prepare(foldCheckpointSql.upsert)
        .bind(
          path,
          checkpoint.offset,
          checkpoint.incarnation,
          checkpoint.formatVersion,
          prepared.inlineData,
          prepared.chunkCount,
          ...guardValues,
          ...guardValues
        )
    );
    const results = await this.db.batch(statements);
    assertMutationChangedOneRow(
      "fold checkpoint committed",
      path,
      results.at(-1)
    );
  }

  async getFoldCheckpoint(
    path: string,
    options?: GetFoldCheckpointOptions
  ): Promise<FoldCheckpoint | null> {
    const result = await this.db
      .prepare(D1_FOLD_CHECKPOINT_SELECT_SQL)
      .bind(path)
      .all<
        FoldCheckpointRow & {
          readonly chunk_index: number | null;
          readonly chunk_data: string | null;
        }
      >();
    const row = result.results[0];
    if (row === undefined) {
      return null;
    }
    const chunks = result.results.flatMap(
      (item): readonly FoldCheckpointChunkRow[] =>
        item.chunk_index === null || item.chunk_data === null
          ? []
          : [{ chunk_index: item.chunk_index, data: item.chunk_data }]
    );
    return materializeFoldCheckpoint(path, row, chunks, options);
  }

  async get(path: string, options?: SqlGetOptions): Promise<SqlGetResult> {
    const stream = await this.getStreamRow(path);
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
      options?.renewTtl === false
        ? stream
        : await this.touchStream(path, stream);

    const startOffset = options?.offset ?? initialOffset();
    const window = await this.readWindow(
      path,
      startOffset,
      readStream.next_offset,
      readStream.content_type,
      readStream.incarnation
    );

    return {
      messages: window.messages,
      incarnation: readStream.incarnation,
      nextOffset: window.nextOffset,
      upToDate: window.upToDate,
      cursor: calculateCursor(),
      etag: generateETag(path, startOffset, window.nextOffset),
      contentType: readStream.content_type,
      closed: readStream.closed === 1 && window.upToDate,
    };
  }

  async head(path: string): Promise<SqlHeadResult | null> {
    const stream = await this.getStreamRow(path);
    if (!stream) {
      this.streamCache.delete(path);
      return null;
    }
    assertStreamLive(path, { deleted: stream.deleted === 1 });

    return {
      incarnation: stream.incarnation,
      contentType: stream.content_type,
      nextOffset: stream.next_offset,
      etag: generateETag(path, initialOffset(), stream.next_offset),
      closed: stream.closed === 1,
      ttlSeconds: stream.ttl_seconds ?? undefined,
      expiresAt: stream.expires_at ?? undefined,
    };
  }

  async getStreamStorageState(
    path: string
  ): Promise<StreamStorageState | null> {
    const stream = await this.getStreamRow(path);
    if (!stream || stream.deleted === 1) {
      return null;
    }
    return streamStorageState(stream);
  }

  async getAppendEndOffset(
    path: string,
    batchOffset: number,
    incarnation?: StreamIncarnation
  ): Promise<Offset | null> {
    if (batchOffset < 0) {
      return initialOffset();
    }
    const stream = await this.getStreamRow(path);
    if (!stream || stream.deleted === 1) {
      return null;
    }
    assertStreamIncarnation(path, stream.incarnation, incarnation);
    if (batchOffset >= stream.append_count) {
      return null;
    }
    const row = await this.db
      .prepare(
        `SELECT chunk_index, chunk_count, end_offset FROM stream_chunks
         WHERE path = ? AND incarnation = ? AND append_index = ?
         ORDER BY chunk_index DESC LIMIT 1`
      )
      .bind(path, stream.incarnation, batchOffset + 1)
      .first<{
        readonly chunk_index: number;
        readonly chunk_count: number;
        readonly end_offset: Offset;
      }>();
    if (row === null || row.chunk_index !== row.chunk_count - 1) {
      throw new StreamConflictError(
        `stream append chunks are incomplete: ${path}`
      );
    }
    return row.end_offset;
  }

  async readAppendBatches(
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
      limit > MAX_D1_APPEND_GROUPS_PER_READ ||
      !Number.isSafeInteger(maxBytes) ||
      maxBytes <= 0
    ) {
      throw new RangeError(
        `append batch reads require a non-negative start, a limit from 1 to ${MAX_D1_APPEND_GROUPS_PER_READ}, and a positive byte budget`
      );
    }
    if (incarnation === undefined) {
      throw new StreamConflictError(`stream incarnation is missing: ${path}`);
    }
    const result = await this.db
      .prepare(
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
         ORDER BY chunks.append_index, chunks.chunk_index`
      )
      .bind(
        path,
        incarnation,
        startAppendIndex + 1,
        startAppendIndex + limit + 1,
        path,
        incarnation,
        maxBytes
      )
      .all<ChunkRow>();
    const batches = readSqlAppendBatches(
      path,
      incarnation,
      startAppendIndex,
      result.results
    );
    result.results.length = 0;
    return batches;
  }

  async delete(path: string): Promise<void> {
    const stream = await this.getStreamRow(path);
    if (!stream) {
      return;
    }

    assertStreamLive(path, { deleted: stream.deleted === 1 });

    if (stream.child_count > 0) {
      const result = await bindStreamMutationGuard(
        this.db.prepare(
          `UPDATE streams SET deleted = 1 WHERE ${guardedStreamWhere}`
        ),
        path,
        streamMutationGuard(stream)
      ).run();
      assertMutationChangedOneRow("delete committed", path, result);
      this.notifyDeleted(path);
      return;
    }

    await this.hardDelete(path, stream);
  }

  async has(path: string): Promise<boolean> {
    const stream = await this.getStreamRow(path);
    return stream !== null && stream.deleted !== 1;
  }

  async waitForData(
    path: string,
    offset: Offset,
    timeoutMs: number,
    options?: SqlWaitOptions
  ): Promise<SqlWaitResult> {
    const stream = await this.getStreamRow(path);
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
      options?.renewTtl === false
        ? stream
        : await this.touchStream(path, stream);

    const readResult = await this.waitWindowResult(path, offset, readStream);
    if (readResult !== undefined) {
      return readResult;
    }

    const latestStream = await this.latestWaitStream(path, readStream);
    if (latestStream === undefined) {
      return {
        messages: [],
        timedOut: false,
        incarnation: readStream.incarnation,
      };
    }

    const latestResult = await this.waitWindowResult(
      path,
      offset,
      latestStream
    );
    if (latestResult !== undefined) {
      return latestResult;
    }

    return await this.waitForParkedResult(
      path,
      offset,
      timeoutMs,
      latestStream
    );
  }

  private async waitWindowResult(
    path: string,
    offset: Offset,
    stream: StreamRow
  ): Promise<SqlWaitResult | undefined> {
    const window = await this.readWindow(
      path,
      offset,
      stream.next_offset,
      stream.content_type,
      stream.incarnation
    );
    if (window.messages.length > 0) {
      return {
        messages: window.messages,
        timedOut: false,
        incarnation: stream.incarnation,
        closed: stream.closed === 1 && window.upToDate,
      };
    }
    return this.closedWaitResult(stream);
  }

  private closedWaitResult(stream: StreamRow): SqlWaitResult | undefined {
    if (stream.closed !== 1) {
      return;
    }
    return {
      messages: [],
      timedOut: false,
      incarnation: stream.incarnation,
      closed: true,
    };
  }

  private async latestWaitStream(
    path: string,
    stream: StreamRow
  ): Promise<StreamRow | undefined> {
    const latest = await this.getStreamRow(path);
    if (
      latest === null ||
      latest.deleted === 1 ||
      latest.incarnation !== stream.incarnation
    ) {
      return;
    }
    return latest;
  }

  private async waitForParkedResult(
    path: string,
    offset: Offset,
    timeoutMs: number,
    stream: StreamRow
  ): Promise<SqlWaitResult> {
    const deferred = await Effect.runPromise(Deferred.make<SqlWaitResult>());
    const waiter: Waiter = {
      deferred,
      offset,
      incarnation: stream.incarnation,
    };
    this.addWaiter(path, waiter);
    try {
      const parkedResult = await this.readParkedWaiterResult(
        path,
        offset,
        stream.incarnation
      );
      if (parkedResult !== undefined) {
        return parkedResult;
      }

      const timeout = Effect.as(Effect.delay(Effect.void, timeoutMs), {
        messages: [],
        timedOut: true,
        incarnation: stream.incarnation,
      } satisfies SqlWaitResult);
      return await Effect.runPromise(
        Effect.race(Deferred.await(deferred), timeout)
      );
    } finally {
      this.removeWaiter(path, waiter);
    }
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

  private async getProducerState(
    stream: StreamRow,
    producer: SqlAppendOptions["producer"]
  ): Promise<ProducerState | undefined> {
    if (producer === undefined) {
      return;
    }

    const row = await this.db
      .prepare(
        "SELECT epoch, seq FROM stream_producers WHERE path = ? AND incarnation = ? AND producer_id = ? AND EXISTS (SELECT 1 FROM streams WHERE streams.path = stream_producers.path AND streams.incarnation = stream_producers.incarnation AND streams.deleted = 0)"
      )
      .bind(stream.path, stream.incarnation, producer.id)
      .first<ProducerRow>();
    if (row) {
      return { epoch: row.epoch, seq: row.seq };
    }

    return;
  }

  private appendStatements(
    path: string,
    stream: StreamRow,
    append: PreparedAppendPayload,
    producerDecision: ProducerAppendDecision,
    lastSeq: string | null,
    closed: boolean,
    lastAccessedAt: number | null,
    options: SqlAppendOptions | undefined
  ): D1PreparedStatement[] {
    const statements: D1PreparedStatement[] = [];
    const guard: AppendCommitGuard = {
      ...appendCommitGuard(stream, options?.precondition),
    };
    const nextProducerSequence =
      stream.producer_id !== null && producerDecision._tag === "Accepted"
        ? stream.next_producer_sequence + 1
        : stream.next_producer_sequence;

    if (append.appended) {
      statements.push(
        ...this.guardedAppendChunkStatements(
          path,
          stream.next_offset,
          append,
          guard
        )
      );
    }
    const producerStatement = this.producerStateStatement(
      path,
      producerDecision,
      guard,
      stream.producer_id !== null
    );
    if (producerStatement) {
      statements.push(producerStatement);
    }
    const producerAppendStatement = this.producerAppendStatement(
      path,
      stream.next_offset,
      append,
      producerDecision,
      guard,
      closed,
      options?.producerRetryMetadata,
      options?.submission
    );
    if (producerAppendStatement) {
      statements.push(producerAppendStatement);
    }

    statements.push(
      this.db
        .prepare(
          `UPDATE streams SET next_offset = ?, append_count = ?, last_seq = ?, closed = ?, last_accessed_at = ?, next_producer_sequence = ? WHERE ${appendCommitGuardWhere(guard)}`
        )
        .bind(
          append.nextOffset,
          append.appendCount,
          lastSeq,
          closed ? 1 : 0,
          lastAccessedAt,
          nextProducerSequence,
          ...appendCommitGuardValues(path, guard)
        )
    );

    return statements;
  }

  private async evaluateProducerDecision(
    stream: StreamRow,
    producer: SqlAppendOptions["producer"]
  ): Promise<ProducerAppendDecision> {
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

    const producerState = await this.getProducerState(stream, producer);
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

  private producerStateStatement(
    path: string,
    decision: ProducerAppendDecision,
    guard: AppendCommitGuard,
    claimed: boolean
  ): D1PreparedStatement | undefined {
    if (claimed || decision._tag !== "Accepted") {
      return;
    }

    return this.db
      .prepare(
        `INSERT INTO stream_producers (path, incarnation, producer_id, epoch, seq)
         SELECT ?, ?, ?, ?, ?
         FROM streams
         WHERE ${appendCommitGuardWhere(guard)}
         ON CONFLICT(path, incarnation, producer_id) DO UPDATE SET
           epoch = excluded.epoch,
           seq = excluded.seq`
      )
      .bind(
        path,
        guard.incarnation,
        decision.result.id,
        decision.nextState.epoch,
        decision.nextState.seq,
        ...appendCommitGuardValues(path, guard)
      );
  }

  private producerAppendStatement(
    path: string,
    startOffset: Offset,
    append: PreparedAppendPayload,
    decision: ProducerAppendDecision,
    guard: AppendCommitGuard,
    closed: boolean,
    retryMetadata: SqlAppendOptions["producerRetryMetadata"],
    submission: SqlAppendOptions["submission"]
  ): D1PreparedStatement | undefined {
    if (decision._tag !== "Accepted") {
      return;
    }

    const retryIdentity = normalizeProducerRetryIdentity(
      retryMetadata,
      submission
    );
    return this.db
      .prepare(
        `INSERT INTO stream_producer_appends (path, incarnation, producer_id, epoch, seq, append_index, start_offset, end_offset, data_length, closed, retry_metadata, submission_id, attempt_id)
         SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
         FROM streams
         WHERE ${appendCommitGuardWhere(guard)}`
      )
      .bind(
        path,
        guard.incarnation,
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
        retryIdentity.attemptId ?? null,
        ...appendCommitGuardValues(path, guard)
      );
  }

  private async assertProducerRetryMatches(
    path: string,
    producer: SqlAppendOptions["producer"],
    append: PreparedAppendPayload,
    closed: boolean,
    incarnation: StreamIncarnation,
    retryMetadata: SqlAppendOptions["producerRetryMetadata"],
    submission: SqlAppendOptions["submission"],
    requireContentMatch = true
  ): Promise<ProducerAppendReceiptOffsets> {
    if (producer === undefined) {
      throw new StreamConflictError(
        `producer retry receipt is missing: ${path}`
      );
    }

    const row = await this.db
      .prepare(
        `SELECT append_index, start_offset, end_offset, data_length, closed, retry_metadata, submission_id, attempt_id
         FROM stream_producer_appends
         WHERE path = ? AND incarnation = ? AND producer_id = ? AND epoch = ? AND seq = ?
         AND EXISTS (SELECT 1 FROM streams WHERE streams.path = stream_producer_appends.path AND streams.incarnation = ? AND streams.deleted = 0)`
      )
      .bind(
        path,
        incarnation,
        producer.id,
        producer.epoch,
        producer.seq,
        incarnation
      )
      .first<ProducerAppendRow>();
    if (row === null) {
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
      const matches = await this.appendDataMatches(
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

  private streamInsertStatement(
    path: string,
    prepared: PreparedCreate,
    now: number
  ): D1PreparedStatement {
    return this.db
      .prepare(
        `INSERT INTO streams (path, incarnation, identity_json, content_type, ttl_seconds, expires_at, created_at, last_accessed_at, next_offset, last_seq, producer_id, producer_epoch, next_producer_sequence, append_count, closed, forked_from, fork_offset, fork_sub_offset, child_count, deleted)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
      )
      .bind(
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
  }

  private guardedStreamInsertStatement(
    path: string,
    prepared: PreparedCreate,
    now: number,
    parentPath: string,
    parentGuard: StreamMutationGuard
  ): D1PreparedStatement {
    return this.db
      .prepare(
        `INSERT INTO streams (path, incarnation, identity_json, content_type, ttl_seconds, expires_at, created_at, last_accessed_at, next_offset, last_seq, producer_id, producer_epoch, next_producer_sequence, append_count, closed, forked_from, fork_offset, fork_sub_offset, child_count, deleted)
         SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
         FROM streams
         WHERE ${guardedStreamWhere}`
      )
      .bind(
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
        0,
        ...streamMutationGuardValues(parentPath, parentGuard)
      );
  }

  private initialChunkStatements(
    path: string,
    data: Uint8Array,
    appendEndPositions: readonly number[],
    finalOffset: Offset,
    guard: StreamMutationGuard
  ): D1PreparedStatement[] {
    const statements: D1PreparedStatement[] = [];
    for (const range of initialChunkRanges(
      path,
      data,
      appendEndPositions,
      this.maxChunkBytes,
      finalOffset
    )) {
      statements.push(
        this.guardedInitialChunkInsertStatement(
          path,
          range.appendIndex,
          range.chunkIndex,
          range.chunkCount,
          range.startPos,
          range.chunk,
          range.startOffset,
          range.endOffset,
          guard
        )
      );
    }

    return statements;
  }

  private async readAppendEndPositions(
    path: string,
    incarnation: StreamIncarnation,
    endPos: number
  ): Promise<number[]> {
    if (endPos === 0) {
      return [];
    }

    const result = await this.db
      .prepare(
        `SELECT end_pos
         FROM stream_chunks
         WHERE path = ? AND incarnation = ? AND chunk_index = chunk_count - 1 AND end_pos <= ?
         ORDER BY append_index`
      )
      .bind(path, incarnation, endPos)
      .all<{ end_pos: number }>();

    return result.results.map((row) => row.end_pos);
  }

  /**
   * prepares bounded D1 chunk writes for one encoded append.
   * NOTE: chunks are views over the encoded append so a maximum-size logical batch is not copied once per persisted chunk before the D1 batch executes.
   */
  private guardedAppendChunkStatements(
    path: string,
    startOffset: Offset,
    append: PreparedAppendPayload,
    guard: AppendCommitGuard
  ): D1PreparedStatement[] {
    if (!append.appended) {
      return [];
    }

    const statements: D1PreparedStatement[] = [];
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
      statements.push(
        this.guardedChunkInsertStatement(
          path,
          appendIndex,
          chunkIndex,
          chunkCount,
          startPos,
          chunk,
          offset === 0 ? startOffset : formatOffset(appendIndex, startPos),
          nextOffset === append.data.length
            ? append.nextOffset
            : formatOffset(appendIndex, endPos),
          guard
        )
      );
      chunkIndex += 1;
      offset = nextOffset;
    }

    return statements;
  }

  private guardedInitialChunkInsertStatement(
    path: string,
    appendIndex: number,
    chunkIndex: number,
    chunkCount: number,
    startPos: number,
    data: Uint8Array,
    startOffset: Offset,
    endOffset: Offset,
    guard: StreamMutationGuard
  ): D1PreparedStatement {
    this.assertChunkSize(data.length);
    return this.db
      .prepare(
        `INSERT INTO stream_chunks (path, incarnation, append_index, chunk_index, chunk_count, start_pos, end_pos, start_offset, end_offset, data)
         SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
         FROM streams
         WHERE ${guardedStreamWhere}`
      )
      .bind(
        path,
        guard.incarnation,
        appendIndex,
        chunkIndex,
        chunkCount,
        startPos,
        startPos + data.length,
        startOffset,
        endOffset,
        data,
        ...streamMutationGuardValues(path, guard)
      );
  }

  private guardedChunkInsertStatement(
    path: string,
    appendIndex: number,
    chunkIndex: number,
    chunkCount: number,
    startPos: number,
    data: Uint8Array,
    startOffset: Offset,
    endOffset: Offset,
    guard: AppendCommitGuard
  ): D1PreparedStatement {
    this.assertChunkSize(data.length);
    return this.db
      .prepare(
        `INSERT INTO stream_chunks (path, incarnation, append_index, chunk_index, chunk_count, start_pos, end_pos, start_offset, end_offset, data)
         SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
         FROM streams
         WHERE ${appendCommitGuardWhere(guard)}`
      )
      .bind(
        path,
        guard.incarnation,
        appendIndex,
        chunkIndex,
        chunkCount,
        startPos,
        startPos + data.length,
        startOffset,
        endOffset,
        data,
        ...appendCommitGuardValues(path, guard)
      );
  }

  private async readBytes(
    path: string,
    tailOffset: Offset,
    incarnation: StreamIncarnation
  ): Promise<Uint8Array> {
    const messages = await this.readAllMessages(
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
   * compares a retry through bounded D1 equality statements without returning stored BLOBs.
   * NOTE: metadata is validated first, then each statement binds only a view of the incoming append and returns one integer match result.
   */
  private async appendDataMatches(
    path: string,
    expectedAppendIndex: number,
    startOffset: Offset,
    endOffset: Offset,
    incarnation: StreamIncarnation,
    incoming: Uint8Array
  ): Promise<boolean> {
    const startPos = offsetToBytePos(startOffset);
    const metadata = await this.db
      .prepare(
        `SELECT append_index, incarnation, chunk_index, chunk_count, start_pos, end_pos, start_offset, end_offset, length(data) AS data_length
         FROM stream_chunks
         WHERE path = ? AND incarnation = ? AND append_index = ?
         AND EXISTS (SELECT 1 FROM streams WHERE streams.path = stream_chunks.path AND streams.incarnation = stream_chunks.incarnation AND streams.deleted = 0)
         ORDER BY start_pos`
      )
      .bind(path, incarnation, expectedAppendIndex)
      .all<AppendChunkMetadataRow>();
    assertAppendChunkMetadata(
      path,
      expectedAppendIndex,
      startOffset,
      endOffset,
      incarnation,
      metadata.results,
      incoming.length
    );

    const results = await this.db.batch<{ matches: number }>(
      metadata.results.map((chunk) =>
        this.db
          .prepare(
            `SELECT CASE WHEN EXISTS (
               SELECT 1 FROM stream_chunks
               WHERE path = ? AND incarnation = ? AND append_index = ? AND chunk_index = ?
                 AND chunk_count = ? AND start_pos = ? AND end_pos = ? AND start_offset = ? AND end_offset = ? AND data = ?
                 AND EXISTS (SELECT 1 FROM streams WHERE streams.path = stream_chunks.path AND streams.incarnation = stream_chunks.incarnation AND streams.deleted = 0)
             ) THEN 1 ELSE 0 END AS matches`
          )
          .bind(
            path,
            incarnation,
            chunk.append_index,
            chunk.chunk_index,
            chunk.chunk_count,
            chunk.start_pos,
            chunk.end_pos,
            chunk.start_offset,
            chunk.end_offset,
            incoming.subarray(
              chunk.start_pos - startPos,
              chunk.end_pos - startPos
            )
          )
      )
    );
    return (
      results.length === metadata.results.length &&
      results.every((result) => result.results[0]?.matches === 1)
    );
  }

  private async readForkSourceBytes(
    path: string,
    sourceTailOffset: Offset,
    forkOffset: Offset,
    contentType: string,
    forkSubOffset: number | undefined,
    incarnation: StreamIncarnation
  ): Promise<Uint8Array> {
    const { byteOffset: forkPos, tailPos: sourceTailPos } = validateReadOffset(
      forkOffset,
      sourceTailOffset
    );
    if (sourceTailPos <= this.maxAppendBytes) {
      return await this.readBytes(path, sourceTailOffset, incarnation);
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
    return await this.readPrefixBytes(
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

  private async readPrefixBytes(
    path: string,
    endPos: number,
    incarnation: StreamIncarnation
  ): Promise<Uint8Array> {
    const messages = (
      await this.readMessages(path, initialOffset(), endPos, false, incarnation)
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

  private async readWindow(
    path: string,
    startOffset: Offset,
    tailOffset: Offset,
    contentType: string,
    incarnation: StreamIncarnation
  ): Promise<ReadWindow> {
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
      windowEndPos = await this.boundedJsonWindowEndPos(
        path,
        startPos,
        windowEndPos,
        incarnation
      );
    }
    const result = await this.readMessages(
      path,
      startOffset,
      windowEndPos,
      isJson,
      incarnation,
      MAX_D1_APPEND_GROUPS_PER_READ,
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
  private async boundedJsonWindowEndPos(
    path: string,
    startPos: number,
    proposedEndPos: number,
    incarnation: StreamIncarnation
  ): Promise<number> {
    const row = await this.db
      .prepare(
        `SELECT append_index, chunk_index, chunk_count
         FROM stream_chunks
         WHERE path = ? AND incarnation = ?
           AND EXISTS (SELECT 1 FROM streams WHERE streams.path = stream_chunks.path AND streams.incarnation = stream_chunks.incarnation AND streams.deleted = 0)
           AND ((start_pos < ? AND end_pos > ?) OR (start_pos = ? AND chunk_index > 0))
         ORDER BY start_pos
         LIMIT 1`
      )
      .bind(path, incarnation, proposedEndPos, proposedEndPos, proposedEndPos)
      .first<{
        append_index: number;
        chunk_index: number;
        chunk_count: number;
      }>();
    if (row === null) {
      return proposedEndPos;
    }

    const start = await this.db
      .prepare(
        "SELECT MIN(start_pos) AS start_pos FROM stream_chunks WHERE path = ? AND incarnation = ? AND append_index = ? AND EXISTS (SELECT 1 FROM streams WHERE streams.path = stream_chunks.path AND streams.incarnation = stream_chunks.incarnation AND streams.deleted = 0)"
      )
      .bind(path, incarnation, row.append_index)
      .first<{ start_pos: number | null }>();
    const appendStartPos = start?.start_pos;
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

  private async readAllMessages(
    path: string,
    startOffset: Offset,
    tailOffset: Offset,
    incarnation: StreamIncarnation
  ): Promise<StreamMessage[]> {
    return (
      await this.readMessages(
        path,
        startOffset,
        offsetToBytePos(tailOffset),
        true,
        incarnation
      )
    ).messages;
  }

  private async readMessages(
    path: string,
    startOffset: Offset,
    endPos: number | undefined,
    requireCompleteGroups: boolean,
    incarnation: StreamIncarnation,
    maxAppendGroups?: number,
    allowIncompleteRange = false
  ): Promise<SqlChunkMessagesResult> {
    const startPos = offsetToBytePos(startOffset);
    const rows = await this.readChunkRows(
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

  private async readChunkRows(
    path: string,
    startPos: number,
    incarnation: StreamIncarnation,
    endPos?: number,
    maxAppendGroups?: number
  ): Promise<ChunkRow[]> {
    if (endPos === undefined) {
      const result = await this.db
        .prepare(
          `SELECT append_index, incarnation, chunk_index, chunk_count, start_pos, end_pos, start_offset, end_offset, data
           FROM stream_chunks
           WHERE path = ? AND incarnation = ? AND end_pos > ?
           AND EXISTS (SELECT 1 FROM streams WHERE streams.path = stream_chunks.path AND streams.incarnation = stream_chunks.incarnation AND streams.deleted = 0)
           ORDER BY start_pos`
        )
        .bind(path, incarnation, startPos)
        .all<ChunkRow>();

      return result.results;
    }

    if (maxAppendGroups === undefined) {
      const result = await this.db
        .prepare(
          `SELECT append_index, incarnation, chunk_index, chunk_count, start_pos, end_pos, start_offset, end_offset, data
           FROM stream_chunks
           WHERE path = ? AND incarnation = ? AND end_pos > ? AND start_pos < ?
           AND EXISTS (SELECT 1 FROM streams WHERE streams.path = stream_chunks.path AND streams.incarnation = stream_chunks.incarnation AND streams.deleted = 0)
           ORDER BY start_pos`
        )
        .bind(path, incarnation, startPos, endPos)
        .all<ChunkRow>();

      return result.results;
    }

    const result = await this.db
      .prepare(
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
         AND EXISTS (SELECT 1 FROM streams WHERE streams.path = stream_chunks.path AND streams.incarnation = stream_chunks.incarnation AND streams.deleted = 0)
         ORDER BY start_pos`
      )
      .bind(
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
      .all<ChunkRow>();

    return result.results;
  }

  private addWaiter(path: string, waiter: Waiter): void {
    const pathWaiters = this.waiters.get(path) ?? [];
    pathWaiters.push(waiter);
    this.waiters.set(path, pathWaiters);
  }

  private removeWaiter(path: string, waiter: Waiter): void {
    const currentWaiters = this.waiters.get(path) ?? [];
    const index = currentWaiters.indexOf(waiter);
    if (index === -1) {
      return;
    }

    currentWaiters.splice(index, 1);
    if (currentWaiters.length === 0) {
      this.waiters.delete(path);
      return;
    }
    this.waiters.set(path, currentWaiters);
  }

  /**
   * reads once after a d1 waiter is registered.
   * NOTE: d1 awaits can interleave with appends, so parking before this check closes the notification gap.
   */
  private async readParkedWaiterResult(
    path: string,
    offset: Offset,
    incarnation: StreamIncarnation
  ): Promise<SqlWaitResult | undefined> {
    const stream = await this.getStreamRow(path);
    if (
      stream === null ||
      stream.deleted === 1 ||
      stream.incarnation !== incarnation
    ) {
      return { messages: [], timedOut: false, incarnation };
    }

    const window = await this.readWindow(
      path,
      offset,
      stream.next_offset,
      stream.content_type,
      incarnation
    );
    if (window.messages.length > 0) {
      return {
        messages: window.messages,
        timedOut: false,
        incarnation,
        closed: stream.closed === 1 && window.upToDate,
      };
    }
    if (stream.closed === 1) {
      return { messages: [], timedOut: false, incarnation, closed: true };
    }
  }

  /**
   * wakes parked readers after the append transaction commits.
   * NOTE: a waiter read can detect storage corruption, but that must not turn an already committed append into a reported append failure.
   */
  private async notifyWaitersAfterCommit(
    path: string,
    tailOffset: Offset,
    contentType: string,
    incarnation: StreamIncarnation,
    closed = false
  ): Promise<void> {
    try {
      await this.notifyWaiters(
        path,
        tailOffset,
        contentType,
        incarnation,
        closed
      );
    } catch {
      const waiters = this.waiters.get(path) ?? [];
      this.waiters.delete(path);
      await Effect.runPromise(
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

  private async notifyWaiters(
    path: string,
    tailOffset: Offset,
    contentType: string,
    incarnation: StreamIncarnation,
    closed = false
  ): Promise<void> {
    const waiters = this.waiters.get(path) ?? [];
    this.waiters.set(path, []);

    for (const waiter of waiters) {
      if (await this.settleStaleWaiter(waiter, incarnation)) {
        continue;
      }

      const window = await this.readWaiterWindow(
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

      if (
        await this.settleReadyWaiter(
          waiter,
          window,
          incarnation,
          closedInWindow
        )
      ) {
        continue;
      }

      this.addWaiter(path, waiter);
    }
  }

  private async settleStaleWaiter(
    waiter: Waiter,
    incarnation: StreamIncarnation
  ): Promise<boolean> {
    if (
      waiter.incarnation === undefined ||
      waiter.incarnation === incarnation
    ) {
      return false;
    }
    await this.settleWaiterWithEmptyResult(waiter, incarnation);
    return true;
  }

  private async readWaiterWindow(
    path: string,
    waiter: Waiter,
    tailOffset: Offset,
    contentType: string,
    incarnation: StreamIncarnation
  ): Promise<ReadWindow | undefined> {
    try {
      return await this.readWindow(
        path,
        waiter.offset,
        tailOffset,
        contentType,
        incarnation
      );
    } catch {
      await this.settleWaiterWithEmptyResult(waiter, incarnation);
      return;
    }
  }

  private async settleReadyWaiter(
    waiter: Waiter,
    window: ReadWindow,
    incarnation: StreamIncarnation,
    closed: boolean
  ): Promise<boolean> {
    if (window.messages.length === 0 && !closed) {
      return false;
    }
    await Effect.runPromise(
      Deferred.succeed(waiter.deferred, {
        messages: window.messages,
        timedOut: false,
        incarnation,
        closed,
      })
    );
    return true;
  }

  private async settleWaiterWithEmptyResult(
    waiter: Waiter,
    incarnation: StreamIncarnation
  ): Promise<void> {
    await Effect.runPromise(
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
 * creates a d1 store for canonical transcripts.
 */
export const createStrictD1Store = (
  db: D1Database,
  options?: StrictD1StoreOptions
): D1Store =>
  new D1Store(db, {
    maxAppendBytes:
      options?.maxAppendBytes ?? DEFAULT_D1_STRICT_MAX_APPEND_BYTES,
    ...options,
    requireProducerClaim: true,
  });
