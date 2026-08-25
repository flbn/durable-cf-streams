import type {
  AppendOptions,
  AppendResult,
  FoldCheckpoint,
  GetFoldCheckpointOptions,
  GetOptions,
  GetResult,
  HeadResult,
  Offset,
  ProducerClaim,
  PutOptions,
  PutResult,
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
  WaitResult,
} from "../types.js";

export type StreamStore = {
  put(path: string, options: PutOptions): Promise<PutResult>;

  append(
    path: string,
    data: Uint8Array,
    options?: AppendOptions
  ): Promise<AppendResult>;

  get(path: string, options?: GetOptions): Promise<GetResult>;

  head(path: string): Promise<HeadResult | null>;

  delete(path: string): Promise<void>;

  has(path: string): boolean;

  waitForData(
    path: string,
    offset: Offset,
    timeoutMs: number
  ): Promise<WaitResult>;

  formatResponse(path: string, messages: StreamMessage[]): Uint8Array;
};

/**
 * SQL stream capabilities for incarnation-fenced, append-batch transcript storage.
 * NOTE: whole-value stores intentionally do not implement this interface because their persistence and concurrency limits require different contracts.
 */
export type SqlStreamStore = {
  readonly producerClaimsRequired: boolean;

  put(path: string, options: SqlPutOptions): Promise<SqlPutResult>;

  append(
    path: string,
    data: Uint8Array,
    options?: SqlAppendOptions
  ): Promise<SqlAppendResult>;

  get(path: string, options?: SqlGetOptions): Promise<SqlGetResult>;

  head(path: string): Promise<SqlHeadResult | null>;

  delete(path: string): Promise<void>;

  has(path: string): boolean | Promise<boolean>;

  waitForData(
    path: string,
    offset: Offset,
    timeoutMs: number,
    options?: SqlWaitOptions
  ): Promise<SqlWaitResult>;

  formatResponse(path: string, messages: StreamMessage[]): Uint8Array;

  acquireProducer(path: string, producerId: string): Promise<ProducerClaim>;

  /**
   * returns durable stream metadata needed by consumers that rebuild state from append batches.
   * NOTE: adapter-owned identity is read with the incarnation and producer state so delete and recreate cannot tear one metadata result across generations.
   * NOTE: deleted streams retained for fork lineage return null, matching an absent path.
   */
  getStreamStorageState(path: string): Promise<StreamStorageState | null>;

  /**
   * returns the durable offset at the end of a logical append batch.
   * NOTE: stores that materialize fork prefixes as local bytes can only answer boundaries that are stored for the child incarnation.
   * NOTE: deleted streams retained for fork lineage return null, matching an absent path.
   */
  getAppendEndOffset(
    path: string,
    appendIndex: number,
    incarnation?: StreamIncarnation
  ): Promise<Offset | null>;

  /**
   * returns a bounded window of complete logical append batches in one storage read.
   * NOTE: append indexes are zero-based at this interface even though SQL chunk rows use one-based append indexes.
   */
  readAppendBatches(
    path: string,
    startAppendIndex: number,
    limit: number,
    incarnation?: StreamIncarnation,
    maxBytes?: number
  ): Promise<readonly StreamAppendBatch[]>;

  /**
   * stores one discardable fold checkpoint for the stream path.
   * NOTE: checkpoints are a cache over the stream, not a second transcript authority; consumers must validate offset, incarnation, and format version before using them.
   */
  putFoldCheckpoint(path: string, checkpoint: FoldCheckpoint): Promise<void>;

  /**
   * returns the newest checkpoint for a path, or null when none qualifies.
   * NOTE: `atOrBefore` rejects checkpoints ahead of the target because a fold can only replay forward from the checkpoint.
   * NOTE: a deleted stream retained for fork lineage has no readable checkpoint even though its cache rows still exist.
   */
  getFoldCheckpoint(
    path: string,
    options?: GetFoldCheckpointOptions
  ): Promise<FoldCheckpoint | null>;
};
