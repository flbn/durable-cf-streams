import { ulid } from "ulidx";
import {
  InvalidOffsetError,
  InvalidProducerError,
  PayloadTooLargeError,
  StreamClosedError,
  StreamConflictError,
} from "../errors.js";
import { formatOffset, initialOffset, parseOffset } from "../offsets.js";
import type { ProducerAppendDecision } from "../producer.js";
import { isJsonContentType } from "../protocol.js";
import { StreamIncarnationSchema } from "../schema.js";
import type {
  AppendOptions,
  AppendResult,
  Offset,
  ProducerRetryMetadata,
  PutOptions,
  StreamIncarnation,
  StreamStorageState,
} from "../types.js";
import { prepareForkData, prepareInitialData } from "./utils.js";

const MAX_PRODUCER_RETRY_METADATA_BYTES = 4 * 1024;
const receiptEncoder = new TextEncoder();

type InitialAppendRange = {
  readonly appendIndex: number;
  readonly startPos: number;
  readonly endPos: number;
};

type InitialChunkRange = InitialAppendRange & {
  readonly chunkIndex: number;
  readonly chunkCount: number;
  readonly chunk: Uint8Array;
  readonly startOffset: Offset;
  readonly endOffset: Offset;
};

type NormalizedProducerRetryIdentity = {
  readonly retryMetadata?: string;
  readonly submissionId?: string;
  readonly attemptId?: string;
};

type ProducerRetryReceiptRow = {
  readonly closed: number;
  readonly retry_metadata: string | null;
  readonly submission_id: string | null;
  readonly attempt_id: string | null;
  readonly data_length: number;
};

type StreamStorageStateRow = {
  readonly incarnation: StreamIncarnation;
  readonly identity_json: string | null;
  readonly next_offset: Offset;
  readonly producer_id: string | null;
  readonly producer_epoch: number;
  readonly next_producer_sequence: number;
  readonly append_count: number;
};

export const generateIncarnation = (): StreamIncarnation =>
  StreamIncarnationSchema.make(`inc_${ulid()}`);

export const assertStreamIncarnation = (
  path: string,
  actual: StreamIncarnation,
  expected: StreamIncarnation | undefined
): void => {
  if (expected !== undefined && actual !== expected) {
    throw new StreamConflictError(`stream incarnation is stale: ${path}`);
  }
};

export const validateReadOffset = (
  offset: Offset,
  tailOffset: Offset
): { readonly byteOffset: number; readonly tailPos: number } => {
  const parsedOffset = parseOffset(offset);
  const parsedTailOffset = parseOffset(tailOffset);
  if (
    !(
      parsedOffset &&
      parsedTailOffset &&
      Number.isSafeInteger(parsedOffset.seq) &&
      Number.isSafeInteger(parsedOffset.pos) &&
      Number.isSafeInteger(parsedTailOffset.seq) &&
      Number.isSafeInteger(parsedTailOffset.pos)
    )
  ) {
    throw new InvalidOffsetError(offset);
  }
  if (
    parsedOffset.seq > parsedTailOffset.seq ||
    parsedOffset.pos > parsedTailOffset.pos
  ) {
    throw new InvalidOffsetError(offset);
  }
  return { byteOffset: parsedOffset.pos, tailPos: parsedTailOffset.pos };
};

export const bytesEqual = (left: Uint8Array, right: Uint8Array): boolean => {
  if (left.length !== right.length) {
    return false;
  }
  for (let index = 0; index < left.length; index += 1) {
    if (left[index] !== right[index]) {
      return false;
    }
  }
  return true;
};

const assertPayloadSize = (maxBytes: number, receivedBytes: number): void => {
  if (receivedBytes > maxBytes) {
    throw new PayloadTooLargeError(maxBytes, receivedBytes);
  }
};

const assertProducerRetryText = (name: string, value: string): void => {
  if (value.length === 0) {
    throw new InvalidProducerError(`${name} must not be empty`);
  }
};

/**
 * normalizes producer retry identity before a receipt is compared or persisted.
 * NOTE: SQL stores persist submission ids as columns so exact retries can compare the original authorization identity.
 */
export const normalizeProducerRetryIdentity = (
  metadata: ProducerRetryMetadata | undefined,
  submission: AppendOptions["submission"]
): NormalizedProducerRetryIdentity => {
  if (submission !== undefined && metadata !== undefined) {
    throw new InvalidProducerError(
      "submission cannot be mixed with Producer-Retry-Metadata"
    );
  }
  if (submission !== undefined) {
    assertProducerRetryText("submissionId", submission.submissionId);
    assertProducerRetryText("attemptId", submission.attemptId);
    const encoded = JSON.stringify([
      "submission",
      submission.submissionId,
      submission.attemptId,
    ]);
    assertPayloadSize(
      MAX_PRODUCER_RETRY_METADATA_BYTES,
      receiptEncoder.encode(encoded).length
    );
    return {
      submissionId: submission.submissionId,
      attemptId: submission.attemptId,
    };
  }
  if (metadata === undefined) {
    return {};
  }
  if (typeof metadata === "string") {
    assertProducerRetryText("Producer-Retry-Metadata", metadata);
    assertPayloadSize(
      MAX_PRODUCER_RETRY_METADATA_BYTES,
      receiptEncoder.encode(metadata).length
    );
    return { retryMetadata: metadata };
  }

  assertProducerRetryText("submissionId", metadata.submissionId);
  assertProducerRetryText("attemptId", metadata.attemptId);
  const encoded = JSON.stringify([
    "submission",
    metadata.submissionId,
    metadata.attemptId,
  ]);
  assertPayloadSize(
    MAX_PRODUCER_RETRY_METADATA_BYTES,
    receiptEncoder.encode(encoded).length
  );
  return {
    submissionId: metadata.submissionId,
    attemptId: metadata.attemptId,
  };
};

export const assertProducerRetryReceiptMatches = (
  path: string,
  receipt: ProducerRetryReceiptRow,
  requested: {
    readonly closed: boolean;
    readonly retryMetadata: ProducerRetryMetadata | undefined;
    readonly submission: AppendOptions["submission"];
    readonly dataLength: number;
    readonly requireContentMatch: boolean;
  }
): void => {
  const requestedRetryIdentity = normalizeProducerRetryIdentity(
    requested.retryMetadata,
    requested.submission
  );
  if (
    Number(receipt.closed) !== (requested.closed ? 1 : 0) ||
    receipt.retry_metadata !== (requestedRetryIdentity.retryMetadata ?? null) ||
    receipt.submission_id !== (requestedRetryIdentity.submissionId ?? null) ||
    receipt.attempt_id !== (requestedRetryIdentity.attemptId ?? null)
  ) {
    throw new StreamConflictError(
      `producer sequence has conflicting content: ${path}`
    );
  }
  if (
    requested.requireContentMatch &&
    receipt.data_length !== requested.dataLength
  ) {
    throw new StreamConflictError(
      `producer sequence has conflicting content: ${path}`
    );
  }
};

export const preparedCreateDataLength = (
  data: Uint8Array | undefined,
  contentType: string
): number => {
  if (data === undefined || data.length === 0) {
    return 0;
  }

  return isJsonContentType(contentType)
    ? prepareInitialData({ contentType, data }).data.length
    : data.length;
};

/**
 * maps a materialized create body back to its logical append batches.
 * NOTE: SQL stores use this when a fork copies bytes from a parent so append-boundary readers can still fold from the copied transcript.
 */
const initialAppendRanges = (
  path: string,
  dataLength: number,
  appendEndPositions: readonly number[]
): InitialAppendRange[] => {
  if (dataLength === 0) {
    if (appendEndPositions.length !== 0) {
      throw new StreamConflictError(
        `initial append boundaries are malformed: ${path}`
      );
    }
    return [];
  }

  const ranges: InitialAppendRange[] = [];
  let startPos = 0;
  for (const [index, endPos] of appendEndPositions.entries()) {
    if (
      !Number.isSafeInteger(endPos) ||
      endPos <= startPos ||
      endPos > dataLength
    ) {
      throw new StreamConflictError(
        `initial append boundaries are malformed: ${path}`
      );
    }
    ranges.push({ appendIndex: index + 1, startPos, endPos });
    startPos = endPos;
  }

  if (startPos !== dataLength) {
    throw new StreamConflictError(
      `initial append boundaries are malformed: ${path}`
    );
  }
  return ranges;
};

/**
 * splits materialized create bytes into bounded SQL chunks while preserving logical append boundaries.
 * NOTE: this is shared by d1 and sqlite so their fork/create chunk offsets cannot drift.
 */
export const initialChunkRanges = (
  path: string,
  data: Uint8Array,
  appendEndPositions: readonly number[],
  maxChunkBytes: number,
  finalOffset: Offset
): InitialChunkRange[] => {
  const chunks: InitialChunkRange[] = [];
  for (const range of initialAppendRanges(
    path,
    data.length,
    appendEndPositions
  )) {
    chunks.push(
      ...splitInitialAppendRange(data, range, maxChunkBytes, finalOffset)
    );
  }
  return chunks;
};

const splitInitialAppendRange = (
  data: Uint8Array,
  range: InitialAppendRange,
  maxChunkBytes: number,
  finalOffset: Offset
): InitialChunkRange[] => {
  const chunkCount = Math.ceil((range.endPos - range.startPos) / maxChunkBytes);
  const chunks: InitialChunkRange[] = [];
  let chunkIndex = 0;
  let startPos = range.startPos;
  while (startPos < range.endPos) {
    const endPos = Math.min(startPos + maxChunkBytes, range.endPos);
    chunks.push({
      ...range,
      chunkIndex,
      chunkCount,
      startPos,
      endPos,
      chunk: data.slice(startPos, endPos),
      startOffset: initialChunkStartOffset(
        range.appendIndex,
        chunkIndex,
        startPos
      ),
      endOffset:
        endPos === data.length
          ? finalOffset
          : formatOffset(range.appendIndex, endPos),
    });
    chunkIndex += 1;
    startPos = endPos;
  }
  return chunks;
};

const initialChunkStartOffset = (
  appendIndex: number,
  chunkIndex: number,
  startPos: number
): Offset =>
  startPos === 0
    ? initialOffset()
    : formatOffset(chunkIndex === 0 ? appendIndex - 1 : appendIndex, startPos);

export const prepareForkDataWithTail = (
  sourceData: Uint8Array,
  forkOffset: Offset,
  sourceTailOffset: Offset,
  contentType: string,
  forkSubOffset?: number,
  createData?: Uint8Array
): ReturnType<typeof prepareForkData> => {
  validateReadOffset(forkOffset, sourceTailOffset);
  return prepareForkData(
    sourceData,
    forkOffset,
    contentType,
    forkSubOffset,
    createData
  );
};

export const closedAppendResult = (
  path: string,
  nextOffset: Offset,
  closed: boolean,
  data: Uint8Array,
  options: AppendOptions | undefined,
  decision: ProducerAppendDecision,
  incarnation: StreamIncarnation
): AppendResult | undefined => {
  if (!closed) {
    return;
  }
  if (decision._tag === "Duplicate") {
    return {
      incarnation,
      nextOffset,
      producer: decision.result,
      closed: true,
      appended: false,
    };
  }
  if (options?.close === true && data.length === 0 && !options.producer) {
    return {
      incarnation,
      nextOffset,
      closed: true,
      appended: false,
    };
  }
  throw new StreamClosedError(path, nextOffset);
};

export const streamStorageState = (
  stream: StreamStorageStateRow
): StreamStorageState => ({
  incarnation: stream.incarnation,
  streamIdentityJson: stream.identity_json,
  nextOffset: stream.next_offset,
  producerId: stream.producer_id,
  producerEpoch: stream.producer_epoch,
  nextProducerSequence: stream.next_producer_sequence,
  appendCount: stream.append_count,
});

/**
 * keeps dynamic SQL admission checks tied to a persisted retry identity.
 * NOTE: duplicate producer retries return from the stored receipt before the dynamic precondition runs again, so callers must provide submission identity when they use a precondition.
 */
export const assertAppendPreconditionSubmission = (
  path: string,
  options: AppendOptions | undefined
): void => {
  if (options?.precondition !== undefined && options.submission === undefined) {
    throw new InvalidProducerError(
      `append precondition requires submission retry identity: ${path}`
    );
  }
};

/**
 * enforces the strict SQL append contract used for canonical transcript substrates.
 * NOTE: the store only sees bytes; adapters must classify each append as either submission-authorized or explicitly unowned before calling this path.
 */
export const assertStrictSqlAppend = (
  path: string,
  requireProducerClaim: boolean,
  options: AppendOptions | undefined
): void => {
  if (!requireProducerClaim) {
    return;
  }
  if (options?.producer === undefined) {
    throw new InvalidProducerError(
      `Producer claim required before appending to stream: ${path}`
    );
  }
  if (options.expectedIncarnation === undefined) {
    throw new InvalidProducerError(
      `Stream incarnation required before appending to stream: ${path}`
    );
  }
  if (options.close === true) {
    throw new InvalidProducerError(
      `Strict stream appends cannot close the stream: ${path}`
    );
  }
  if (options.producerRetryMetadata !== undefined) {
    throw new InvalidProducerError(
      `Strict stream appends require structured submission identity: ${path}`
    );
  }
  assertStrictSqlAppendAuthorization(path, options);
};

const assertStrictSqlAppendAuthorization = (
  path: string,
  options: AppendOptions
): void => {
  const hasSubmission = options.submission !== undefined;
  const markedUnowned = options.unownedAppend === true;
  if (hasSubmission && markedUnowned) {
    throw new InvalidProducerError(
      `Strict stream append cannot be both submission-owned and unowned: ${path}`
    );
  }
  if (!(hasSubmission || markedUnowned)) {
    throw new InvalidProducerError(
      `Strict stream append requires submission authorization or unownedAppend: ${path}`
    );
  }
  if (hasSubmission && options.precondition === undefined) {
    throw new InvalidProducerError(
      `Strict stream submission append requires an admission precondition: ${path}`
    );
  }
};

/**
 * keeps strict SQL stream creation empty so the producer fence owns every transcript byte after creation.
 */
export const assertStrictSqlCreate = (
  path: string,
  requireProducerClaim: boolean,
  options: PutOptions
): void => {
  if (!requireProducerClaim) {
    return;
  }
  if (
    options.forkedFrom !== undefined ||
    options.closed === true ||
    (options.data !== undefined && options.data.length > 0)
  ) {
    throw new InvalidProducerError(
      `Producer claim required before writing stream data: ${path}`
    );
  }
};

export const appendResultWithOffset = (
  incarnation: StreamIncarnation,
  offset: Offset | undefined,
  nextOffset: Offset,
  closed: boolean,
  appended: boolean,
  decision: ProducerAppendDecision
): AppendResult => ({
  incarnation,
  ...(offset === undefined ? {} : { offset }),
  nextOffset,
  closed,
  appended,
  ...(decision._tag === "Accepted" ? { producer: decision.result } : {}),
});
