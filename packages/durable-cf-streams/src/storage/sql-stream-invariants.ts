import type { Offset, StreamIncarnation } from "../types.js";
import { CLOUDFLARE_SQL_MAX_VALUE_BYTES } from "./platform-errors.js";

/**
 * shared SQL value, logical-write, and mutation-fence invariants for D1 and Durable Object SQLite.
 */
export type SqlStreamMutationGuard = {
  readonly incarnation: StreamIncarnation;
  readonly nextOffset: Offset;
  readonly appendCount: number;
  readonly closed: number;
  readonly childCount: number;
  readonly deleted: number;
  readonly producerId: string | null;
  readonly producerEpoch: number;
  readonly nextProducerSequence: number;
};

type SqlStreamMutationRow = {
  readonly incarnation: StreamIncarnation;
  readonly next_offset: Offset;
  readonly append_count: number;
  readonly closed: number;
  readonly child_count: number;
  readonly deleted: number;
  readonly producer_id: string | null;
  readonly producer_epoch: number;
  readonly next_producer_sequence: number;
};

type SqlStreamMutationGuardField = {
  readonly column: string;
  readonly operator: "=" | "IS";
  readonly value: (path: string, guard: SqlStreamMutationGuard) => unknown;
};

const SQL_STREAM_MUTATION_GUARD_FIELDS = [
  { column: "path", operator: "=", value: (path) => path },
  {
    column: "incarnation",
    operator: "=",
    value: (_path, guard) => guard.incarnation,
  },
  {
    column: "next_offset",
    operator: "=",
    value: (_path, guard) => guard.nextOffset,
  },
  {
    column: "append_count",
    operator: "=",
    value: (_path, guard) => guard.appendCount,
  },
  {
    column: "closed",
    operator: "=",
    value: (_path, guard) => guard.closed,
  },
  {
    column: "child_count",
    operator: "=",
    value: (_path, guard) => guard.childCount,
  },
  {
    column: "deleted",
    operator: "=",
    value: (_path, guard) => guard.deleted,
  },
  {
    column: "producer_id",
    operator: "IS",
    value: (_path, guard) => guard.producerId,
  },
  {
    column: "producer_epoch",
    operator: "=",
    value: (_path, guard) => guard.producerEpoch,
  },
  {
    column: "next_producer_sequence",
    operator: "=",
    value: (_path, guard) => guard.nextProducerSequence,
  },
] as const satisfies readonly SqlStreamMutationGuardField[];

export const SQL_STREAM_MUTATION_GUARD_WHERE =
  SQL_STREAM_MUTATION_GUARD_FIELDS.map(
    ({ column, operator }) => `${column} ${operator} ?`
  ).join(" AND ");

export const sqlStreamMutationGuard = (
  row: SqlStreamMutationRow
): SqlStreamMutationGuard => ({
  incarnation: row.incarnation,
  nextOffset: row.next_offset,
  appendCount: row.append_count,
  closed: row.closed,
  childCount: row.child_count,
  deleted: row.deleted,
  producerId: row.producer_id,
  producerEpoch: row.producer_epoch,
  nextProducerSequence: row.next_producer_sequence,
});

export const sqlStreamMutationGuardValues = (
  path: string,
  guard: SqlStreamMutationGuard
): readonly unknown[] =>
  SQL_STREAM_MUTATION_GUARD_FIELDS.map((field) => field.value(path, guard));

export const resolveSqlValueBytes = (name: string, value: number): number => {
  if (
    !Number.isSafeInteger(value) ||
    value <= 0 ||
    value > CLOUDFLARE_SQL_MAX_VALUE_BYTES
  ) {
    throw new RangeError(
      `${name} must be an integer between 1 and ${CLOUDFLARE_SQL_MAX_VALUE_BYTES}`
    );
  }
  return value;
};

export const resolveSqlLogicalBytes = (
  name: string,
  value: number,
  maxChunkBytes: number,
  maxChunksPerWrite: number
): number => {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new RangeError(`${name} must be a positive safe integer`);
  }
  if (Math.ceil(value / maxChunkBytes) > maxChunksPerWrite) {
    throw new RangeError(
      `${name} would create more than ${maxChunksPerWrite} SQL chunks per write`
    );
  }
  return value;
};
