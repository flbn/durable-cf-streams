import { StreamConflictError } from "../errors.js";
import {
  formatOffset,
  initialOffset,
  offsetToBytePos,
  parseOffset,
} from "../offsets.js";
import type {
  Offset,
  StreamAppendBatch,
  StreamIncarnation,
  StreamMessage,
} from "../types.js";

export type SqlChunkRow = {
  readonly append_index: number;
  readonly incarnation: string;
  readonly chunk_index: number;
  readonly chunk_count: number;
  readonly start_pos: number;
  readonly end_pos: number;
  readonly start_offset: Offset;
  readonly end_offset: Offset;
  readonly data: ArrayBuffer;
};

type SqlChunkReadGroup = {
  appendIndex: number;
  chunkCount: number;
  nextChunkIndex: number;
  sawFinalChunk: boolean;
};

export type SqlChunkReadContinuity = {
  group: SqlChunkReadGroup | undefined;
};

export type SqlChunkMessagesResult = {
  readonly messages: StreamMessage[];
  readonly nextOffset: Offset;
};

type SqlChunkMessage = {
  readonly appendIndex: number;
  readonly message: StreamMessage;
  readonly nextOffset: Offset;
  readonly endPos: number;
  readonly startPos: number;
};

type PendingMessage = {
  readonly appendIndex: number;
  readonly offset: Offset;
  readonly parts: Uint8Array[];
  readonly byteLength: number;
};

export const createSqlChunkReadContinuity = (): SqlChunkReadContinuity => ({
  group: undefined,
});

/**
 * rebuilds stream messages from SQL chunk rows.
 * NOTE: this is the corruption boundary for SQL stores; missing, overlapping, malformed, or out-of-order chunks fail before callers receive bytes.
 */
export const readSqlChunkMessages = (
  path: string,
  startOffset: Offset,
  incarnation: StreamIncarnation,
  chunks: readonly SqlChunkRow[],
  endPos?: number,
  requireCompleteGroups = endPos === undefined,
  allowIncompleteRange = false
): SqlChunkMessagesResult => {
  const startPos = offsetToBytePos(startOffset);
  const limitEndPos = endPos ?? Number.POSITIVE_INFINITY;
  const messages: StreamMessage[] = [];
  let expectedStart = startPos;
  let nextOffset = startOffset;
  let pending: PendingMessage | undefined;
  const chunkContinuity = createSqlChunkReadContinuity();

  for (const chunk of chunks) {
    const result = readSqlChunkMessage(path, {
      startOffset,
      streamStartPos: startPos,
      limitEndPos,
      incarnation,
      chunk,
      chunkContinuity,
      requireCompleteGroups,
    });
    if (result === undefined) {
      continue;
    }
    assertSqlChunkMessageStartsAtExpectedPosition(path, result, expectedStart);
    pending = appendPendingMessage(messages, pending, result);
    nextOffset = result.nextOffset;
    expectedStart = result.endPos;
    if (expectedStart >= limitEndPos) {
      break;
    }
  }

  assertSqlChunkReadFinished(path, chunkContinuity, {
    requireCompleteGroups,
  });
  if (
    endPos !== undefined &&
    expectedStart < limitEndPos &&
    !allowIncompleteRange
  ) {
    throw new StreamConflictError(`stream chunk range is incomplete: ${path}`);
  }
  flushPendingMessage(messages, pending);

  return { messages, nextOffset };
};

/**
 * rebuilds a bounded run of complete logical appends from one ordered SQL result.
 * NOTE: SQL rows use one-based append indexes while canonical transcript consumers use zero-based batch indexes.
 * NOTE: chunk ranges remain views over SQL row buffers until each logical append is materialized once; SQL callers release their row arrays before decoding the returned batches.
 */
export const readSqlAppendBatches = (
  path: string,
  incarnation: StreamIncarnation,
  startAppendIndex: number,
  chunks: readonly SqlChunkRow[]
): readonly StreamAppendBatch[] => {
  if (chunks.length === 0) {
    return [];
  }

  let expectedAppendIndex = startAppendIndex + 1;
  for (const chunk of chunks) {
    if (chunk.chunk_index !== 0) {
      continue;
    }
    if (chunk.append_index !== expectedAppendIndex) {
      throw new StreamConflictError(
        `stream append range is incomplete: ${path}`
      );
    }
    expectedAppendIndex += 1;
  }

  const first = chunks[0];
  if (first === undefined) {
    return [];
  }
  const { messages } = readSqlChunkMessages(
    path,
    first.start_offset,
    incarnation,
    chunks
  );
  if (messages.length !== expectedAppendIndex - startAppendIndex - 1) {
    throw new StreamConflictError(`stream append range is incomplete: ${path}`);
  }
  return messages.map((message, index) => ({
    appendIndex: startAppendIndex + index,
    data: message.data,
  }));
};

/**
 * compares one stored logical append with incoming bytes while validating every chunk boundary.
 * NOTE: callers can pass a SQLite cursor so maximum-size retries never retain or reconstruct the complete stored append in memory.
 */
export const sqlAppendChunksEqual = (
  path: string,
  expectedAppendIndex: number,
  startOffset: Offset,
  endOffset: Offset,
  incarnation: StreamIncarnation,
  chunks: Iterable<SqlChunkRow>,
  incoming: Uint8Array
): boolean => {
  const startPos = offsetToBytePos(startOffset);
  const endPos = offsetToBytePos(endOffset);
  const continuity = createSqlChunkReadContinuity();
  const comparison: SqlAppendComparison = {
    sawChunk: false,
    firstOffset: undefined,
    finalOffset: undefined,
    expectedStart: startPos,
    equal: incoming.length === endPos - startPos,
  };

  for (const chunk of chunks) {
    compareSqlAppendChunk(path, {
      chunk,
      expectedAppendIndex,
      incarnation,
      startPos,
      endPos,
      incoming,
      continuity,
      comparison,
    });
  }

  assertSqlChunkReadFinished(path, continuity, {
    requireCompleteGroups: true,
  });
  assertSqlAppendComparisonFinished(
    path,
    comparison,
    startOffset,
    endOffset,
    endPos
  );
  return comparison.equal;
};

type SqlAppendComparison = {
  sawChunk: boolean;
  firstOffset: Offset | undefined;
  finalOffset: Offset | undefined;
  expectedStart: number;
  equal: boolean;
};

const compareSqlAppendChunk = (
  path: string,
  input: {
    readonly chunk: SqlChunkRow;
    readonly expectedAppendIndex: number;
    readonly incarnation: StreamIncarnation;
    readonly startPos: number;
    readonly endPos: number;
    readonly incoming: Uint8Array;
    readonly continuity: SqlChunkReadContinuity;
    readonly comparison: SqlAppendComparison;
  }
): void => {
  if (input.chunk.incarnation !== input.incarnation) {
    throw new StreamConflictError(`stream chunk incarnation is stale: ${path}`);
  }
  assertSqlChunkReadContinuity(path, input.continuity, input.chunk, {
    requireCompleteGroups: true,
  });
  if (
    input.chunk.append_index !== input.expectedAppendIndex ||
    input.chunk.start_pos !== input.comparison.expectedStart ||
    input.chunk.end_pos > input.endPos
  ) {
    throw new StreamConflictError(`stream append range is incomplete: ${path}`);
  }
  input.comparison.firstOffset ??= input.chunk.start_offset;
  input.comparison.sawChunk = true;
  input.comparison.equal &&= chunkMatchesIncoming(
    input.chunk,
    input.incoming,
    input.startPos
  );
  input.comparison.expectedStart = input.chunk.end_pos;
  input.comparison.finalOffset = input.chunk.end_offset;
};

const chunkMatchesIncoming = (
  chunk: SqlChunkRow,
  incoming: Uint8Array,
  startPos: number
): boolean => {
  const data = new Uint8Array(chunk.data);
  const incomingStart = chunk.start_pos - startPos;
  for (let index = 0; index < data.length; index += 1) {
    if (data[index] !== incoming[incomingStart + index]) {
      return false;
    }
  }
  return true;
};

const assertSqlAppendComparisonFinished = (
  path: string,
  comparison: SqlAppendComparison,
  startOffset: Offset,
  endOffset: Offset,
  endPos: number
): void => {
  if (
    !comparison.sawChunk ||
    comparison.firstOffset !== startOffset ||
    comparison.expectedStart !== endPos ||
    comparison.finalOffset !== endOffset
  ) {
    throw new StreamConflictError(`stream append range is incomplete: ${path}`);
  }
};

const readSqlChunkMessage = (
  path: string,
  options: {
    readonly startOffset: Offset;
    readonly streamStartPos: number;
    readonly limitEndPos: number;
    readonly incarnation: StreamIncarnation;
    readonly chunk: SqlChunkRow;
    readonly chunkContinuity: SqlChunkReadContinuity;
    readonly requireCompleteGroups: boolean;
  }
): SqlChunkMessage | undefined => {
  if (options.chunk.incarnation !== options.incarnation) {
    throw new StreamConflictError(`stream chunk incarnation is stale: ${path}`);
  }
  assertSqlChunkReadContinuity(path, options.chunkContinuity, options.chunk, {
    requireCompleteGroups: options.requireCompleteGroups,
  });
  return chunkMessage(
    options.startOffset,
    options.streamStartPos,
    options.limitEndPos,
    options.chunk
  );
};

const assertSqlChunkMessageStartsAtExpectedPosition = (
  path: string,
  result: SqlChunkMessage,
  expectedStart: number
): void => {
  if (result.startPos !== expectedStart) {
    throw new StreamConflictError(`stream chunk range is incomplete: ${path}`);
  }
};

/**
 * checks SQL chunk rows before bytes leave storage.
 * NOTE: bounded reads may begin or end inside one logical append, so only completed groups must match their recorded count.
 */
export const assertSqlChunkReadContinuity = (
  path: string,
  state: SqlChunkReadContinuity,
  chunk: SqlChunkRow,
  options: { readonly requireCompleteGroups: boolean }
): void => {
  assertSqlChunkMetadata(path, chunk);

  if (
    state.group !== undefined &&
    state.group.appendIndex !== chunk.append_index
  ) {
    assertSqlChunkReadGroupComplete(path, state.group, options);
    state.group = undefined;
  }

  if (state.group === undefined) {
    if (options.requireCompleteGroups && chunk.chunk_index !== 0) {
      throw new StreamConflictError(
        `stream chunk rows are not contiguous: ${path}`
      );
    }
    state.group = {
      appendIndex: chunk.append_index,
      chunkCount: chunk.chunk_count,
      nextChunkIndex: chunk.chunk_index,
      sawFinalChunk: false,
    };
  }

  if (state.group.chunkCount !== chunk.chunk_count) {
    throw new StreamConflictError(
      `stream chunk rows do not match the recorded count: ${path}`
    );
  }
  if (state.group.nextChunkIndex !== chunk.chunk_index) {
    throw new StreamConflictError(
      `stream chunk rows are not contiguous: ${path}`
    );
  }

  state.group.nextChunkIndex = chunk.chunk_index + 1;
  state.group.sawFinalChunk = chunk.chunk_index === chunk.chunk_count - 1;
};

export const assertSqlChunkReadFinished = (
  path: string,
  state: SqlChunkReadContinuity,
  options: { readonly requireCompleteGroups: boolean }
): void => {
  if (state.group === undefined) {
    return;
  }
  assertSqlChunkReadGroupComplete(path, state.group, options);
};

const assertSqlChunkReadGroupComplete = (
  path: string,
  group: SqlChunkReadGroup,
  options: { readonly requireCompleteGroups: boolean }
): void => {
  if (
    (options.requireCompleteGroups || group.sawFinalChunk) &&
    group.nextChunkIndex !== group.chunkCount
  ) {
    throw new StreamConflictError(
      `stream chunk rows do not match the recorded count: ${path}`
    );
  }
};

const assertSqlChunkMetadata = (path: string, chunk: SqlChunkRow): void => {
  if (
    !Number.isSafeInteger(chunk.append_index) ||
    chunk.append_index <= 0 ||
    typeof chunk.incarnation !== "string" ||
    chunk.incarnation.length === 0 ||
    !Number.isSafeInteger(chunk.chunk_index) ||
    chunk.chunk_index < 0 ||
    !Number.isSafeInteger(chunk.chunk_count) ||
    chunk.chunk_count <= 0 ||
    chunk.chunk_index >= chunk.chunk_count ||
    !Number.isSafeInteger(chunk.start_pos) ||
    chunk.start_pos < 0 ||
    !Number.isSafeInteger(chunk.end_pos) ||
    chunk.end_pos <= chunk.start_pos ||
    new Uint8Array(chunk.data).length !== chunk.end_pos - chunk.start_pos ||
    offsetToBytePos(chunk.start_offset) !== chunk.start_pos ||
    offsetToBytePos(chunk.end_offset) !== chunk.end_pos ||
    !hasExpectedChunkOffsetSeq(chunk)
  ) {
    throw new StreamConflictError(
      `stream chunk metadata is malformed: ${path}`
    );
  }
};

const hasExpectedChunkOffsetSeq = (chunk: SqlChunkRow): boolean => {
  const startOffset = parseOffset(chunk.start_offset);
  const endOffset = parseOffset(chunk.end_offset);
  if (startOffset === null || endOffset === null) {
    return false;
  }

  if (!hasExpectedChunkEndOffsetSeq(chunk, endOffset.seq)) {
    return false;
  }
  if (chunk.start_pos === 0) {
    return chunk.chunk_index === 0 && chunk.start_offset === initialOffset();
  }
  const expectedStartSeq =
    chunk.chunk_index === 0 ? chunk.append_index - 1 : chunk.append_index;
  if (startOffset.seq !== expectedStartSeq) {
    return false;
  }
  return chunk.start_offset !== initialOffset();
};

/**
 * checks that chunk end offsets line up with their logical append group.
 * NOTE: a fork copied to a JSON sub-offset can end the final copied chunk at a higher sequence than the copied chunk group because the fork offset points inside a flattened JSON batch.
 */
const hasExpectedChunkEndOffsetSeq = (
  chunk: SqlChunkRow,
  endOffsetSeq: number
): boolean =>
  chunk.chunk_index === chunk.chunk_count - 1
    ? endOffsetSeq >= chunk.append_index
    : endOffsetSeq === chunk.append_index;

const chunkMessageRange = (
  streamStartPos: number,
  limitEndPos: number,
  chunk: SqlChunkRow
): { readonly startPos: number; readonly endPos: number } | undefined => {
  const startPos = Math.max(streamStartPos, chunk.start_pos);
  const endPos = Math.min(limitEndPos, chunk.end_pos);
  return startPos < endPos ? { startPos, endPos } : undefined;
};

const chunkMessageOffset = (
  startOffset: Offset,
  streamStartPos: number,
  chunk: SqlChunkRow,
  messageStartPos: number
): Offset => {
  if (messageStartPos === streamStartPos) {
    return startOffset;
  }
  return messageStartPos === chunk.start_pos
    ? chunk.start_offset
    : formatOffset(chunk.append_index, messageStartPos);
};

const chunkMessageNextOffset = (
  chunk: SqlChunkRow,
  messageEndPos: number
): Offset =>
  messageEndPos === chunk.end_pos
    ? chunk.end_offset
    : formatOffset(chunk.append_index, messageEndPos);

const chunkMessage = (
  startOffset: Offset,
  streamStartPos: number,
  limitEndPos: number,
  chunk: SqlChunkRow
): SqlChunkMessage | undefined => {
  const range = chunkMessageRange(streamStartPos, limitEndPos, chunk);
  if (range === undefined) {
    return;
  }

  const chunkData = new Uint8Array(chunk.data);
  return {
    appendIndex: chunk.append_index,
    startPos: range.startPos,
    endPos: range.endPos,
    nextOffset: chunkMessageNextOffset(chunk, range.endPos),
    message: {
      offset: chunkMessageOffset(
        startOffset,
        streamStartPos,
        chunk,
        range.startPos
      ),
      timestamp: Date.now(),
      data: chunkData.subarray(
        range.startPos - chunk.start_pos,
        range.endPos - chunk.start_pos
      ),
    },
  };
};

const appendPendingMessage = (
  messages: StreamMessage[],
  pending: PendingMessage | undefined,
  chunk: SqlChunkMessage
): PendingMessage => {
  if (pending === undefined || pending.appendIndex !== chunk.appendIndex) {
    flushPendingMessage(messages, pending);
    return {
      appendIndex: chunk.appendIndex,
      offset: chunk.message.offset,
      parts: [chunk.message.data],
      byteLength: chunk.message.data.length,
    };
  }

  pending.parts.push(chunk.message.data);
  return {
    ...pending,
    byteLength: pending.byteLength + chunk.message.data.length,
  };
};

const flushPendingMessage = (
  messages: StreamMessage[],
  pending: PendingMessage | undefined
): void => {
  if (pending === undefined) {
    return;
  }

  const data = new Uint8Array(pending.byteLength);
  let offset = 0;
  for (const part of pending.parts) {
    data.set(part, offset);
    offset += part.length;
  }
  messages.push({ offset: pending.offset, timestamp: Date.now(), data });
};
