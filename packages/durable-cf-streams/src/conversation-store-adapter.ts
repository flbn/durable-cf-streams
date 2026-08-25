/**
 * adapts strict SQL streams to the upstream conversation store interface and storage rules.
 * Source: https://github.com/withastro/flue/blob/bf86b8726f5ba189844185fdbeca0e194344ded1/packages/runtime/src/runtime/conversation-stream-store.ts
 */

import { CONVERSATION_MAX_BATCH_STRING_LENGTH } from "./conversation-store-limits.js";
import {
  InvalidIncarnationError,
  InvalidProducerError,
  isStreamError,
  PayloadTooLargeError,
  StreamConflictError,
  StreamNotFoundError,
} from "./errors.js";
import {
  formatConversationBatchOffset,
  parseConversationBatchOffset,
  parseOffset,
} from "./offsets.js";
import { StreamIncarnationSchema } from "./schema.js";
import type { SqlStreamStore } from "./storage/interface.js";
import type {
  AppendPrecondition,
  Offset,
  ProducerClaim,
  ProducerSubmission,
  StreamIncarnation,
} from "./types.js";

export type ConversationStreamIdentity = {
  readonly agentName: string;
  readonly instanceId: string;
};

export type ConversationProducerClaim = {
  readonly producerId: string;
  readonly producerEpoch: number;
  readonly incarnation: string;
  readonly nextProducerSequence: number;
  readonly offset: string;
};

export type ConversationStreamBatch<Record> = {
  readonly offset: string;
  readonly records: Record[];
};

export type ConversationStreamReadResult<Record> = {
  readonly batches: ConversationStreamBatch<Record>[];
  readonly nextOffset: string;
  readonly upToDate: boolean;
};

export type ConversationStreamMeta = {
  readonly identity: ConversationStreamIdentity;
  readonly incarnation: string;
  readonly nextOffset: string;
  readonly producerId: string | null;
  readonly producerEpoch: number;
  readonly nextProducerSequence: number;
};

export type ConversationFoldCheckpoint = {
  readonly offset: string;
  readonly incarnation: string;
  readonly formatVersion: number;
  readonly data: string;
};

export type ConversationAppendInput<Record> = {
  readonly path: string;
  readonly producerId: string;
  readonly producerEpoch: number;
  readonly incarnation: string;
  readonly producerSequence: number;
  readonly submission?: ProducerSubmission;
  readonly records: readonly Record[];
};

type ConversationReadOptions = {
  readonly offset?: string;
  readonly limit?: number;
};

export type ConversationAppendAuthorization =
  | {
      readonly kind: "unowned";
    }
  | {
      readonly kind: "submission";
      readonly submission: ProducerSubmission;
      readonly precondition: AppendPrecondition;
    };

export type ConversationAppendAuthorizationInput<Record> = {
  readonly path: string;
  readonly identity: ConversationStreamIdentity;
  readonly submission: ProducerSubmission | undefined;
  readonly records: readonly Record[];
};

export type ConversationStoreFailureInput = {
  readonly operation: string;
  readonly path: string;
  readonly reason: string;
};

export type ConversationStoreAdapterOptions<Record> = {
  /**
   * max `JSON.stringify(records).length` accepted for one canonical batch.
   * NOTE: the value must be a positive safe integer no greater than the cited upstream contract's 12 MiB serialized batch ceiling.
   */
  readonly maxBatchStringLength?: number;
  /**
   * classifies one serialized record batch before it reaches strict SQL storage.
   * NOTE: keep this pure and put mutable submission, joined delivery, and terminalizing settlement checks in the returned `precondition`; strict SQL storage skips that precondition for exact producer retries.
   */
  readonly classifyAppend: (
    input: ConversationAppendAuthorizationInput<Record>
  ) => ConversationAppendAuthorization;
  /**
   * creates the public error required by the conversation-store contract.
   * Source: https://github.com/withastro/flue/blob/bf86b8726f5ba189844185fdbeca0e194344ded1/packages/runtime/src/errors.ts#L476-L486
   */
  readonly createFailure: (input: ConversationStoreFailureInput) => Error;
  /**
   * identifies an error already created by `createFailure` so synchronous authorization checks retain its exact identity.
   */
  readonly isFailure?: (error: unknown) => boolean;
};

export type ConversationStore<Record> = {
  createStream(
    path: string,
    identity: ConversationStreamIdentity
  ): Promise<void>;
  acquireProducer(
    path: string,
    producerId: string
  ): Promise<ConversationProducerClaim>;
  append(
    input: ConversationAppendInput<Record>
  ): Promise<{ readonly offset: string }>;
  read(
    path: string,
    options?: ConversationReadOptions
  ): Promise<ConversationStreamReadResult<Record>>;
  getMeta(path: string): Promise<ConversationStreamMeta | null>;
  subscribe(path: string, listener: () => void): () => void;
  putFoldCheckpoint?(
    path: string,
    checkpoint: ConversationFoldCheckpoint
  ): Promise<void>;
  getFoldCheckpoint?(
    path: string,
    options?: { readonly atOrBefore?: string }
  ): Promise<ConversationFoldCheckpoint | null>;
};

const CONVERSATION_STORE_CONTENT_TYPE = "application/octet-stream";
const DEFAULT_CONVERSATION_READ_LIMIT = 100;
const MAX_CONVERSATION_READ_LIMIT = 1000;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export const conversationAgentStreamPath = (
  identity: ConversationStreamIdentity
): string => `agents/${identity.agentName}/${identity.instanceId}`;

export const parseConversationAgentStreamPath = (
  path: string
): ConversationStreamIdentity | null => {
  const parts = path.split("/");
  if (parts.length !== 3 || parts[0] !== "agents") {
    return null;
  }
  const agentName = parts[1];
  const instanceId = parts[2];
  if (!(agentName && instanceId)) {
    return null;
  }
  return { agentName, instanceId };
};

/**
 * wraps a strict SQL store with the cited upstream conversation-stream shape.
 * NOTE: use `createStrictSqliteStore` or `createStrictD1Store`; generic stores do not enforce the single-producer transcript fence this wrapper relies on.
 */
export const createConversationStore = <Record>(
  store: SqlStreamStore,
  options: ConversationStoreAdapterOptions<Record>
): ConversationStore<Record> => {
  assertStrictConversationStore(store);
  const resolvedOptions = {
    ...options,
    maxBatchStringLength: resolveConversationBatchStringLength(
      options.maxBatchStringLength
    ),
  };
  const listeners = new Map<string, Set<() => void>>();
  const notify = (path: string): void => {
    for (const listener of listeners.get(path) ?? []) {
      try {
        listener();
      } catch {
        // NOTE: listener failures must not break durable append acknowledgement.
      }
    }
  };
  const conversationStore: ConversationStore<Record> = {
    async createStream(path, identity) {
      await runConversationOperation("create", path, options, async () => {
        const validIdentity = toConversationIdentity(identity, "create", path);
        await store.put(path, {
          contentType: CONVERSATION_STORE_CONTENT_TYPE,
          streamIdentityJson: serializeConversationIdentity(validIdentity),
        });
      });
    },

    async acquireProducer(path, producerId) {
      return await runConversationOperation(
        "acquire_producer",
        path,
        options,
        async () => {
          const claim = await store.acquireProducer(path, producerId);
          return conversationProducerClaim(claim);
        }
      );
    },

    async append(input) {
      return await runConversationOperation("append", input.path, options, () =>
        appendConversationBatch(store, input, resolvedOptions, notify)
      );
    },

    async read(path, readOptions) {
      return await runConversationOperation("read", path, options, () =>
        readConversationPage<Record>(store, path, readOptions)
      );
    },

    async getMeta(path) {
      return await runConversationOperation(
        "get_meta",
        path,
        options,
        async () => {
          const state = await readStorageState(store, path);
          if (state === null || state.streamIdentityJson === null) {
            return null;
          }
          return {
            identity: parseConversationIdentity(state.streamIdentityJson, path),
            incarnation: state.incarnation,
            nextOffset: formatConversationBatchOffset(state.appendCount - 1),
            producerId: state.producerId,
            producerEpoch: state.producerEpoch,
            nextProducerSequence: state.nextProducerSequence,
          };
        }
      );
    },

    subscribe(path, listener) {
      const pathListeners = listeners.get(path) ?? new Set<() => void>();
      pathListeners.add(listener);
      listeners.set(path, pathListeners);
      return () => {
        pathListeners.delete(listener);
        if (pathListeners.size === 0) {
          listeners.delete(path);
        }
      };
    },
  };
  conversationStore.putFoldCheckpoint = async (path, checkpoint) => {
    await runConversationOperation(
      "put_fold_checkpoint",
      path,
      options,
      async () => {
        const localOffset = await localFoldCheckpointOffset(
          store,
          path,
          checkpoint.offset,
          checkpoint.incarnation
        );
        await store.putFoldCheckpoint(path, {
          ...checkpoint,
          offset: localOffset,
          incarnation: parseConversationIncarnation(checkpoint.incarnation),
        });
      }
    );
  };
  conversationStore.getFoldCheckpoint = (path, checkpointOptions) =>
    runConversationOperation("get_fold_checkpoint", path, options, () =>
      readConversationFoldCheckpoint(store, path, checkpointOptions)
    );

  return conversationStore;
};

const assertStrictConversationStore = (store: SqlStreamStore): void => {
  if (!store.producerClaimsRequired) {
    throw new InvalidProducerError(
      "conversation storage requires producer claims"
    );
  }
};

const appendConversationBatch = async <Record>(
  store: SqlStreamStore,
  input: ConversationAppendInput<Record>,
  options: ConversationStoreAdapterOptions<Record>,
  notify: (path: string) => void
): Promise<{ readonly offset: string }> => {
  if (input.records.length === 0) {
    throw new StreamConflictError(
      `canonical batch cannot be empty: ${input.path}`
    );
  }
  const state = await readStorageState(store, input.path);
  if (state === null || state.streamIdentityJson === null) {
    throw new StreamNotFoundError(`stream identity not found: ${input.path}`);
  }
  const identity = parseConversationIdentity(
    state.streamIdentityJson,
    input.path
  );
  const authorization = classifyConversationAppend(input, identity, options);
  const encoded = encodeConversationBatch(
    input.records,
    options.maxBatchStringLength
  );
  const result = await store.append(input.path, encoded, {
    contentType: CONVERSATION_STORE_CONTENT_TYPE,
    expectedIncarnation: parseConversationIncarnation(input.incarnation),
    producer: {
      id: input.producerId,
      epoch: input.producerEpoch,
      seq: input.producerSequence,
    },
    ...(authorization.kind === "submission"
      ? {
          submission: authorization.submission,
          precondition: authorization.precondition,
        }
      : { unownedAppend: true as const }),
  });
  if (result.appended === true) {
    notify(input.path);
  }
  return {
    offset: conversationOffsetFromLocalStartOffset(input.path, result.offset),
  };
};

const readConversationPage = async <Record>(
  store: SqlStreamStore,
  path: string,
  options: ConversationReadOptions | undefined
): Promise<ConversationStreamReadResult<Record>> => {
  const state = await readStorageState(store, path);
  if (state === null) {
    return { batches: [], nextOffset: "-1", upToDate: true };
  }
  const head = state.appendCount - 1;
  if (options?.offset === "now") {
    return {
      batches: [],
      nextOffset: formatConversationBatchOffset(head),
      upToDate: true,
    };
  }
  const startAfter = parseConversationReadOffset(path, options?.offset ?? "-1");
  if (startAfter > head) {
    throw new StreamConflictError(
      `read offset is beyond the canonical stream head: ${path}`
    );
  }
  const end = Math.min(
    head,
    startAfter + clampConversationReadLimit(options?.limit)
  );
  const batches = await readConversationBatches<Record>(
    store,
    path,
    state.incarnation,
    startAfter + 1,
    end
  );
  const nextOffset =
    batches.at(-1)?.offset ?? formatConversationBatchOffset(startAfter);
  return {
    batches,
    nextOffset,
    upToDate: parseConversationReadOffset(path, nextOffset) >= head,
  };
};

const runConversationOperation = async <Result, Record>(
  operation: string,
  path: string,
  options: ConversationStoreAdapterOptions<Record>,
  execute: () => Promise<Result>
): Promise<Result> => {
  try {
    return await execute();
  } catch (error) {
    if (options.isFailure?.(error) === true) {
      throw error;
    }
    if (isStreamError(error) || error instanceof RangeError) {
      throw options.createFailure({
        operation,
        path,
        reason: error.message,
      });
    }
    throw error;
  }
};

/**
 * validates an incarnation at the public compatibility boundary.
 * NOTE: schema parse failures are implementation details; callers receive the same public store failure as every other invalid stream argument.
 */
const parseConversationIncarnation = (
  incarnation: string
): StreamIncarnation => {
  try {
    return StreamIncarnationSchema.make(incarnation);
  } catch {
    throw new InvalidIncarnationError(incarnation);
  }
};

const assertConversationBatchStringLength = (
  length: number,
  maxLength = CONVERSATION_MAX_BATCH_STRING_LENGTH
): void => {
  if (length > maxLength) {
    throw new PayloadTooLargeError(maxLength, length);
  }
};

/**
 * resolves the canonical serialized-batch ceiling once when the adapter is created.
 * NOTE: callers can narrow the ceiling for tests or deployment policy, but cannot widen the transcript contract.
 */
const resolveConversationBatchStringLength = (
  value = CONVERSATION_MAX_BATCH_STRING_LENGTH
): number => {
  if (
    !Number.isSafeInteger(value) ||
    value <= 0 ||
    value > CONVERSATION_MAX_BATCH_STRING_LENGTH
  ) {
    throw new RangeError(
      `maxBatchStringLength must be a positive safe integer no greater than ${CONVERSATION_MAX_BATCH_STRING_LENGTH}`
    );
  }
  return value;
};

/**
 * encodes one canonical batch after enforcing its serialized string ceiling.
 * NOTE: keeping the serialized string inside this synchronous boundary lets it be collected before SQL storage retains the encoded bytes for an awaited write.
 */
const encodeConversationBatch = (
  records: readonly unknown[],
  maxLength: number | undefined
): Uint8Array => {
  const serialized = JSON.stringify(records);
  assertConversationBatchStringLength(serialized.length, maxLength);
  return encoder.encode(serialized);
};

const conversationProducerClaim = (
  claim: ProducerClaim
): ConversationProducerClaim => ({
  producerId: claim.id,
  producerEpoch: claim.epoch,
  incarnation: claim.incarnation,
  nextProducerSequence: claim.nextSeq,
  offset: conversationOffsetFromLocalNextOffset(
    "producer claim",
    claim.nextOffset
  ),
});

const classifyConversationAppend = <Record>(
  input: {
    readonly path: string;
    readonly submission?: ProducerSubmission;
    readonly records: readonly Record[];
  },
  identity: ConversationStreamIdentity,
  options: ConversationStoreAdapterOptions<Record>
): ConversationAppendAuthorization => {
  assertConversationRecordOwnership(input);
  const authorization = options.classifyAppend({
    path: input.path,
    identity,
    submission: input.submission,
    records: input.records,
  });
  if (authorization.kind === "unowned") {
    if (input.submission !== undefined) {
      throw new InvalidProducerError(
        `submission append cannot be marked unowned: ${input.path}`
      );
    }
    return authorization;
  }
  if (
    input.submission === undefined ||
    authorization.submission.submissionId !== input.submission.submissionId ||
    authorization.submission.attemptId !== input.submission.attemptId
  ) {
    throw new InvalidProducerError(
      `append authorization does not match submission: ${input.path}`
    );
  }
  return authorization;
};

/**
 * proves the ownership facts available in the serialized batch before storage sees opaque bytes.
 * NOTE: a different submission id is allowed only for a turn-boundary delivery; the returned transactional precondition must prove that delivery is joined into the authorized host submission.
 * Source: https://github.com/withastro/flue/blob/bf86b8726f5ba189844185fdbeca0e194344ded1/packages/runtime/src/runtime/conversation-stream-store.ts#L921-L1000
 */
const assertConversationRecordOwnership = <Record>(input: {
  readonly path: string;
  readonly submission?: ProducerSubmission;
  readonly records: readonly Record[];
}): void => {
  const ownership = input.records.map(conversationRecordOwnership);
  if (ownership.some((item) => item.kind === "invalid")) {
    throw new InvalidProducerError(
      `record submission ownership is incomplete: ${input.path}`
    );
  }
  const owned = ownership.filter(
    (item): item is ConversationOwnedRecord => item.kind === "owned"
  );
  if (owned.length === 0) {
    return;
  }
  if (input.submission === undefined) {
    throw new InvalidProducerError(
      `submission-owned records require an attempt authorization: ${input.path}`
    );
  }
  if (owned.some((item) => item.attemptId !== input.submission?.attemptId)) {
    throw new InvalidProducerError(
      `record ownership does not match the authorized attempt: ${input.path}`
    );
  }
};

type ConversationRecordOwnership =
  | { readonly kind: "unowned" }
  | { readonly kind: "invalid" }
  | ConversationOwnedRecord;

type ConversationOwnedRecord = {
  readonly kind: "owned";
  readonly attemptId: string;
};

const conversationRecordOwnership = <Record>(
  record: Record
): ConversationRecordOwnership => {
  if (typeof record !== "object" || record === null) {
    return { kind: "unowned" };
  }
  const submissionId = (record as { readonly submissionId?: unknown })
    .submissionId;
  const attemptId = (record as { readonly attemptId?: unknown }).attemptId;
  if (submissionId === undefined && attemptId === undefined) {
    return { kind: "unowned" };
  }
  if (typeof submissionId !== "string" || typeof attemptId !== "string") {
    return { kind: "invalid" };
  }
  return { kind: "owned", attemptId };
};

const conversationOffsetFromLocalStartOffset = (
  path: string,
  offset: string | undefined
): string => {
  const parsed = offset === undefined ? null : parseOffset(offset);
  if (parsed === null) {
    throw new StreamConflictError(`append offset is missing: ${path}`);
  }
  return formatConversationBatchOffset(parsed.seq);
};

const conversationOffsetFromLocalNextOffset = (
  path: string,
  offset: string
): string => {
  const parsed = parseOffset(offset);
  if (parsed === null) {
    throw new StreamConflictError(`stream offset is invalid: ${path}`);
  }
  return formatConversationBatchOffset(parsed.seq - 1);
};

const readStorageState = async (store: SqlStreamStore, path: string) =>
  await store.getStreamStorageState(path);

const localFoldCheckpointOffset = async (
  store: SqlStreamStore,
  path: string,
  conversationOffset: string,
  incarnation: string
) => {
  const appendIndex = parseConversationReadOffset(path, conversationOffset);
  if (appendIndex < 0) {
    throw new StreamConflictError(`fold checkpoint offset is invalid: ${path}`);
  }
  const localOffset = await store.getAppendEndOffset(
    path,
    appendIndex,
    parseConversationIncarnation(incarnation)
  );
  if (localOffset === null) {
    throw new StreamConflictError(
      `fold checkpoint is ahead of stream: ${path}`
    );
  }
  return localOffset;
};

const localOptionalFoldCheckpointOffset = async (
  store: SqlStreamStore,
  path: string,
  conversationOffset: string
): Promise<Offset | null | undefined> => {
  const appendIndex = parseConversationReadOffset(path, conversationOffset);
  if (appendIndex < 0) {
    return null;
  }
  const localOffset = await store.getAppendEndOffset(path, appendIndex);
  if (localOffset === null) {
    const state = await readStorageState(store, path);
    if (state === null) {
      return null;
    }
    if (appendIndex >= state.appendCount) {
      return;
    }
    throw new StreamConflictError(
      `fold checkpoint bound is missing from stream: ${path}`
    );
  }
  return localOffset;
};

const readConversationFoldCheckpoint = async (
  store: SqlStreamStore,
  path: string,
  options?: { readonly atOrBefore?: string }
): Promise<ConversationFoldCheckpoint | null> => {
  const atOrBefore =
    options?.atOrBefore === undefined
      ? undefined
      : await localOptionalFoldCheckpointOffset(
          store,
          path,
          options.atOrBefore
        );
  if (atOrBefore === null) {
    return null;
  }
  const checkpoint = await store.getFoldCheckpoint(
    path,
    atOrBefore === undefined ? undefined : { atOrBefore }
  );
  if (checkpoint === null) {
    return null;
  }
  return {
    ...checkpoint,
    offset: conversationOffsetFromLocalNextOffset(path, checkpoint.offset),
  };
};

const serializeConversationIdentity = (
  identity: ConversationStreamIdentity
): string =>
  JSON.stringify({
    agentName: identity.agentName,
    instanceId: identity.instanceId,
  });

const parseConversationIdentity = (
  identityJson: string,
  path: string
): ConversationStreamIdentity => {
  let value: unknown;
  try {
    value = JSON.parse(identityJson);
  } catch {
    throw new StreamConflictError(`stream identity is malformed: ${path}`);
  }
  return toConversationIdentity(value, "read", path);
};

const readConversationBatches = async <Record>(
  store: SqlStreamStore,
  path: string,
  incarnation: StreamIncarnation,
  start: number,
  end: number
): Promise<ConversationStreamBatch<Record>[]> => {
  if (end < start) {
    return [];
  }
  const batches = await store.readAppendBatches(
    path,
    start,
    end - start + 1,
    incarnation
  );
  if (batches.length === 0 || batches.length > end - start + 1) {
    throw new StreamConflictError(`canonical batch range is missing: ${path}`);
  }
  return batches.map((batch, index) => {
    const appendIndex = start + index;
    if (batch.appendIndex !== appendIndex) {
      throw new StreamConflictError(
        `canonical batch range is incomplete: ${path}`
      );
    }
    return {
      offset: formatConversationBatchOffset(appendIndex),
      records: parseConversationBatchRecords<Record>(path, batch.data),
    };
  });
};

/**
 * decodes and parses one canonical batch at the storage corruption boundary.
 * NOTE: invalid UTF-8 or non-array JSON fails the read instead of silently replacing bytes and changing canonical transcript content.
 */
const parseConversationBatchRecords = <Record>(
  path: string,
  data: Uint8Array
): Record[] => {
  let value: unknown;
  try {
    value = JSON.parse(decoder.decode(data));
  } catch {
    throw new StreamConflictError(`canonical batch is malformed: ${path}`);
  }
  if (!Array.isArray(value)) {
    throw new StreamConflictError(`canonical batch is malformed: ${path}`);
  }
  return value as Record[];
};

const parseConversationReadOffset = (path: string, offset: string): number => {
  const parsed = parseConversationBatchOffset(offset);
  if (parsed === null) {
    throw new StreamConflictError(`invalid canonical stream offset: ${path}`);
  }
  return parsed;
};

const toConversationIdentity = (
  value: unknown,
  operation: string,
  path: string
): ConversationStreamIdentity => {
  if (
    typeof value !== "object" ||
    value === null ||
    typeof (value as { readonly agentName?: unknown }).agentName !== "string" ||
    typeof (value as { readonly instanceId?: unknown }).instanceId !==
      "string" ||
    (value as ConversationStreamIdentity).agentName.length === 0 ||
    (value as ConversationStreamIdentity).instanceId.length === 0
  ) {
    throw new StreamConflictError(
      `${operation}: stream identity is invalid: ${path}`
    );
  }
  return value as ConversationStreamIdentity;
};

const clampConversationReadLimit = (limit: number | undefined): number => {
  if (limit === undefined || !Number.isSafeInteger(limit) || limit <= 0) {
    return DEFAULT_CONVERSATION_READ_LIMIT;
  }
  return Math.min(limit, MAX_CONVERSATION_READ_LIMIT);
};
