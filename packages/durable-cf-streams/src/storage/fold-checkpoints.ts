import {
  InvalidOffsetError,
  PayloadTooLargeError,
  StreamConflictError,
} from "../errors.js";
import { compareOffsets, parseOffset } from "../offsets.js";
import { StreamIncarnationSchema } from "../schema.js";
import type {
  FoldCheckpoint,
  GetFoldCheckpointOptions,
  Offset,
  StreamIncarnation,
} from "../types.js";
import { assertStreamIncarnation } from "./sql-storage-utils.js";
import { assertStreamLive } from "./utils.js";

export const FOLD_CHECKPOINT_CHUNK_LENGTH = 512 * 1024;

/**
 * validates the aggregate checkpoint ceiling against the transaction's row budget.
 * NOTE: rejecting impossible configurations at construction keeps every accepted checkpoint inside one bounded atomic write.
 */
export const resolveFoldCheckpointStringLength = (
  name: string,
  value: number,
  maxChunks: number
): number => {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new RangeError(`${name} must be a positive safe integer`);
  }
  const requiredChunks = Math.ceil(value / FOLD_CHECKPOINT_CHUNK_LENGTH);
  if (requiredChunks > maxChunks) {
    throw new RangeError(
      `${name} requires ${requiredChunks} checkpoint chunks; maxCheckpointChunks is ${maxChunks}`
    );
  }
  return value;
};

export type PreparedFoldCheckpoint = {
  readonly inlineData: string | null;
  readonly chunks: readonly string[];
  readonly chunkCount: number | null;
};

export type FoldCheckpointChunkRow = {
  readonly chunk_index: number;
  readonly data: string;
};

export type FoldCheckpointRow = {
  readonly head_offset: Offset;
  readonly incarnation: StreamIncarnation;
  readonly format_version: number;
  readonly data: string | null;
  readonly chunk_count: number | null;
};

export type FoldCheckpointWriteState = {
  readonly incarnation: StreamIncarnation;
  readonly nextOffset: Offset;
  readonly deleted: boolean;
};

export type FoldCheckpointSql = {
  readonly deleteChunks: string;
  readonly insertChunk: string;
  readonly upsert: string;
};

export const FOLD_CHECKPOINT_SELECT_SQL =
  "SELECT checkpoint.head_offset, checkpoint.incarnation, checkpoint.format_version, checkpoint.data, checkpoint.chunk_count FROM stream_fold_checkpoints AS checkpoint INNER JOIN streams AS stream ON stream.path = checkpoint.path AND stream.incarnation = checkpoint.incarnation WHERE checkpoint.path = ? AND stream.deleted = 0";

export const FOLD_CHECKPOINT_CHUNKS_SELECT_SQL =
  "SELECT chunk_index, data FROM stream_fold_checkpoint_chunks WHERE path = ? AND head_offset = ? AND incarnation = ? AND format_version = ? ORDER BY chunk_index";

/**
 * builds the shared guarded SQL plan used by SQLite and D1 checkpoint writes.
 * NOTE: keeping the delete, chunk insert, and metadata upsert predicates together prevents the two SQL backends from drifting on stream-generation fencing and last-write-wins behavior.
 */
export const createFoldCheckpointSql = (
  guardedStreamWhere: string
): FoldCheckpointSql => ({
  deleteChunks: `DELETE FROM stream_fold_checkpoint_chunks
      WHERE path = ?
        AND EXISTS (SELECT 1 FROM streams WHERE ${guardedStreamWhere})`,
  insertChunk: `INSERT INTO stream_fold_checkpoint_chunks
      (path, head_offset, incarnation, format_version, chunk_index, data)
      SELECT ?, ?, ?, ?, ?, ?
      WHERE EXISTS (SELECT 1 FROM streams WHERE ${guardedStreamWhere})`,
  upsert: `INSERT INTO stream_fold_checkpoints (path, head_offset, incarnation, format_version, data, chunk_count)
      SELECT ?, ?, ?, ?, ?, ?
      WHERE EXISTS (SELECT 1 FROM streams WHERE ${guardedStreamWhere})
      ON CONFLICT(path) DO UPDATE SET
        head_offset = excluded.head_offset,
        incarnation = excluded.incarnation,
        format_version = excluded.format_version,
        data = excluded.data,
        chunk_count = excluded.chunk_count
      WHERE EXISTS (SELECT 1 FROM streams WHERE ${guardedStreamWhere})`,
});

/**
 * validates one checkpoint against the current stream generation before building its atomic replacement.
 * NOTE: checkpoints are a one-slot cache, so every valid write supersedes the previous head regardless of offset.
 */
export const prepareFoldCheckpointWrite = (
  path: string,
  checkpoint: FoldCheckpoint,
  stream: FoldCheckpointWriteState,
  maxCheckpointStringLength: number
): PreparedFoldCheckpoint => {
  assertStreamLive(path, { deleted: stream.deleted });
  assertStreamIncarnation(path, stream.incarnation, checkpoint.incarnation);
  if (compareOffsets(checkpoint.offset, stream.nextOffset) === 1) {
    throw new StreamConflictError(
      `fold checkpoint is ahead of stream: ${path}`
    );
  }
  return prepareFoldCheckpoint(checkpoint, maxCheckpointStringLength);
};

export const materializeFoldCheckpoint = (
  path: string,
  row: FoldCheckpointRow,
  chunks: readonly FoldCheckpointChunkRow[],
  options?: GetFoldCheckpointOptions
): FoldCheckpoint | null => {
  if (!isFoldCheckpointAtOrBefore(row.head_offset, options)) {
    return null;
  }
  return {
    offset: row.head_offset,
    incarnation: row.incarnation,
    formatVersion: row.format_version,
    data: row.data ?? readFoldCheckpointChunks(path, row.chunk_count, chunks),
  };
};

/**
 * prepares a fold checkpoint for SQL storage.
 * NOTE: checkpoint data is still one logical snapshot; chunks only keep individual SQL values bounded and are reassembled before callers see data.
 */
export const prepareFoldCheckpoint = (
  checkpoint: FoldCheckpoint,
  maxCheckpointStringLength: number
): PreparedFoldCheckpoint => {
  assertFoldCheckpoint(checkpoint);
  if (checkpoint.data.length > maxCheckpointStringLength) {
    throw new PayloadTooLargeError(
      maxCheckpointStringLength,
      checkpoint.data.length
    );
  }
  if (checkpoint.data.length <= FOLD_CHECKPOINT_CHUNK_LENGTH) {
    return { inlineData: checkpoint.data, chunks: [], chunkCount: null };
  }

  const chunks = splitFoldCheckpointData(checkpoint.data);
  return { inlineData: null, chunks, chunkCount: chunks.length };
};

/**
 * checks whether a stored checkpoint can seed a fold that targets the requested offset.
 * NOTE: a checkpoint ahead of the target is unusable because stream folds only replay forward.
 */
export const isFoldCheckpointAtOrBefore = (
  offset: Offset,
  options?: GetFoldCheckpointOptions
): boolean => {
  assertFoldCheckpointOffset(offset);
  if (options?.atOrBefore === undefined) {
    return true;
  }
  assertFoldCheckpointOffset(options.atOrBefore);
  return compareOffsets(offset, options.atOrBefore) <= 0;
};

/**
 * reassembles checkpoint chunks after validating the recorded count and indexes.
 * NOTE: this is the torn-write boundary for checkpoint reads; missing or reordered chunks fail instead of returning a plausible partial snapshot.
 */
export const readFoldCheckpointChunks = (
  path: string,
  chunkCount: number | null,
  chunks: readonly FoldCheckpointChunkRow[]
): string => {
  if (chunkCount === null || chunkCount <= 0) {
    throw new StreamConflictError(
      `fold checkpoint row has neither data nor chunks: ${path}`
    );
  }
  if (chunks.length !== chunkCount) {
    throw new StreamConflictError(
      `fold checkpoint chunk rows do not match the recorded count: ${path}`
    );
  }

  const parts: string[] = [];
  for (const [index, chunk] of chunks.entries()) {
    if (chunk.chunk_index !== index || typeof chunk.data !== "string") {
      throw new StreamConflictError(
        `fold checkpoint chunk rows are not contiguous: ${path}`
      );
    }
    parts.push(chunk.data);
  }
  return parts.join("");
};

const assertFoldCheckpoint = (checkpoint: FoldCheckpoint): void => {
  assertFoldCheckpointOffset(checkpoint.offset);
  StreamIncarnationSchema.make(checkpoint.incarnation);
  if (
    !Number.isSafeInteger(checkpoint.formatVersion) ||
    checkpoint.formatVersion < 0
  ) {
    throw new RangeError(
      "fold checkpoint formatVersion must be a non-negative safe integer"
    );
  }
  if (typeof checkpoint.data !== "string") {
    throw new TypeError("fold checkpoint data must be a string");
  }
};

const assertFoldCheckpointOffset = (offset: Offset): void => {
  if (parseOffset(offset) === null) {
    throw new InvalidOffsetError(offset);
  }
};

/**
 * splits checkpoint text directly into bounded SQL values without an encode/decode copy of the complete snapshot.
 * NOTE: a boundary moves past a high surrogate so an astral character is never split across rows.
 * Source: https://github.com/withastro/flue/blob/bf86b8726f5ba189844185fdbeca0e194344ded1/packages/runtime/src/runtime/conversation-stream-store.ts#L152-L177
 */
const splitFoldCheckpointData = (data: string): string[] => {
  const chunks: string[] = [];
  let start = 0;
  while (start < data.length) {
    let end = Math.min(start + FOLD_CHECKPOINT_CHUNK_LENGTH, data.length);
    const last = data.charCodeAt(end - 1);
    if (end < data.length && last >= 0xd8_00 && last <= 0xdb_ff) {
      end += 1;
    }
    chunks.push(data.slice(start, end));
    start = end;
  }
  return chunks;
};
