export type {
  Cursor,
  ETag,
  Offset,
  ProducerState,
  ProducerStateMap,
  StreamIncarnation,
} from "./schema.js";

import type { Cursor, ETag, Offset, StreamIncarnation } from "./schema.js";

export type StreamMessage = {
  readonly offset: Offset;
  readonly timestamp: number;
  readonly data: Uint8Array;
};

export type StreamMetadata = {
  readonly path: string;
  readonly contentType: string;
  readonly ttlSeconds?: number;
  readonly expiresAt?: string;
  readonly createdAt: number;
  readonly lastAccessedAt?: number;
  readonly closed?: boolean;
  readonly forkedFrom?: string;
  readonly forkOffset?: Offset;
  readonly forkSubOffset?: number;
  readonly childCount?: number;
  readonly deleted?: boolean;
};

export type PutOptions = {
  readonly contentType?: string;
  readonly ttlSeconds?: number;
  readonly expiresAt?: string;
  readonly data?: Uint8Array;
  readonly closed?: boolean;
  readonly forkedFrom?: string;
  readonly forkOffset?: Offset;
  readonly forkSubOffset?: number;
};

export type PutResult = {
  readonly created: boolean;
  readonly nextOffset: Offset;
  readonly contentType: string;
  readonly closed?: boolean;
};

/**
 * extra append fence owned by the caller's higher-level admission model.
 * NOTE: strict SQL consumers use this to keep submission admission and stream append commit in one checked operation.
 * NOTE: d1 predicates are SQL fragments, so callers must pass static trusted SQL and put dynamic values in `bindings`.
 */
export type AppendPrecondition =
  | {
      readonly kind: "sync";
      readonly assert: () => void;
    }
  | {
      readonly kind: "d1-exists";
      readonly existsSql: string;
      readonly bindings?: readonly unknown[];
    };

export type ProducerSubmission = {
  readonly submissionId: string;
  readonly attemptId: string;
};

export type ProducerRetryMetadata = string | ProducerSubmission;

export type AppendOptions = {
  readonly contentType?: string;
  readonly seq?: string;
  readonly producer?: ProducerAppendOptions;
  readonly close?: boolean;
};

export type AppendResult = {
  readonly nextOffset: Offset;
  readonly producer?: ProducerAppendResult;
  readonly closed?: boolean;
  readonly appended?: boolean;
};

export type ProducerAppendOptions = {
  readonly id: string;
  readonly epoch: number;
  readonly seq: number;
};

export type ProducerAppendResult = {
  readonly id: string;
  readonly epoch: number;
  readonly seq: number;
  readonly duplicate: boolean;
};

export type ProducerClaim = {
  readonly id: string;
  readonly epoch: number;
  readonly nextSeq: number;
  readonly incarnation: StreamIncarnation;
  readonly nextOffset: Offset;
};

export type StreamStorageState = {
  readonly incarnation: StreamIncarnation;
  readonly streamIdentityJson: string | null;
  readonly nextOffset: Offset;
  readonly producerId: string | null;
  readonly producerEpoch: number;
  readonly nextProducerSequence: number;
  readonly appendCount: number;
};

export type StreamAppendBatch = {
  readonly appendIndex: number;
  readonly data: Uint8Array;
};

export type FoldCheckpoint = {
  /**
   * stream offset the folded state reflects.
   */
  readonly offset: Offset;
  /**
   * stream incarnation the folded state was cut from.
   */
  readonly incarnation: StreamIncarnation;
  /**
   * codec and fold-semantics version owned by the consumer.
   */
  readonly formatVersion: number;
  /**
   * serialized folded state.
   */
  readonly data: string;
};

export type GetFoldCheckpointOptions = {
  /**
   * return the checkpoint only when it can be folded forward to this offset.
   */
  readonly atOrBefore?: Offset;
};

export type GetOptions = {
  readonly offset?: Offset;
};

export type GetResult = {
  readonly messages: StreamMessage[];
  readonly nextOffset: Offset;
  readonly upToDate: boolean;
  readonly cursor: Cursor;
  readonly etag: ETag;
  readonly contentType: string;
  readonly closed: boolean;
};

export type HeadResult = {
  readonly contentType: string;
  readonly nextOffset: Offset;
  readonly etag: ETag;
  readonly closed: boolean;
  readonly ttlSeconds?: number;
  readonly expiresAt?: string;
};

export type WaitResult = {
  readonly messages: StreamMessage[];
  readonly timedOut: boolean;
  readonly closed?: boolean;
};

export type SqlPutOptions = PutOptions & {
  readonly expectedIncarnation?: StreamIncarnation;
  /**
   * adapter-owned stream identity that must commit with create.
   * NOTE: canonical transcript stores keep identity as storage metadata, not as bytes in the stream body.
   */
  readonly streamIdentityJson?: string;
};

export type SqlPutResult = PutResult & {
  /**
   * generation minted when the path is first created.
   * NOTE: clients that retain offsets across delete and recreate must fence later reads and writes with this value.
   */
  readonly incarnation: StreamIncarnation;
};

export type SqlAppendOptions = AppendOptions & {
  readonly expectedIncarnation?: StreamIncarnation;
  /**
   * retry identity stored with a producer receipt and compared when that exact producer append is retried.
   * NOTE: use the structured submission form for submission and attempt ids because duplicate producer appends return from the stored receipt before dynamic preconditions run again.
   */
  readonly producerRetryMetadata?: ProducerRetryMetadata;
  /**
   * submission identity stored with the producer receipt and compared on exact retries.
   * NOTE: strict SQL stores require a matching `precondition` so the admission check commits with the append.
   */
  readonly submission?: ProducerSubmission;
  /**
   * marks a strict SQL append as carrying no submission-owned records.
   * NOTE: strict SQL stores cannot inspect opaque bytes; set this only after the adapter has parsed the append body and proved every record is unowned.
   */
  readonly unownedAppend?: true;
  readonly precondition?: AppendPrecondition;
};

export type SqlAppendResult = AppendResult & {
  readonly offset?: Offset;
  readonly incarnation: StreamIncarnation;
};

export type SqlGetOptions = GetOptions & {
  readonly expectedIncarnation?: StreamIncarnation;
  /**
   * NOTE: set to false for live reads that must not perform metadata writes while they wait outside a serialized owner.
   */
  readonly renewTtl?: boolean;
};

export type SqlGetResult = GetResult & {
  readonly incarnation: StreamIncarnation;
};

export type SqlHeadResult = HeadResult & {
  readonly incarnation: StreamIncarnation;
};

export type SqlWaitOptions = {
  readonly expectedIncarnation?: StreamIncarnation;
  /**
   * NOTE: set to false for live waits that do not perform metadata writes while they wait outside a serialized owner.
   */
  readonly renewTtl?: boolean;
};

export type SqlWaitResult = WaitResult & {
  readonly incarnation: StreamIncarnation;
};
