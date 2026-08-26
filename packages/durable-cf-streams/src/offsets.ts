import { isOffsetString, OffsetSchema } from "./schema.js";
import type { Offset } from "./types.js";

export type ParsedOffset = {
  readonly seq: number;
  readonly pos: number;
};

const INITIAL_OFFSET = OffsetSchema.make("0000000000000000_0000000000000000");
const SENTINEL_OFFSET = "-1";

export const initialOffset = (): Offset => INITIAL_OFFSET;

export const isSentinelOffset = (offset: string): boolean =>
  offset === SENTINEL_OFFSET;

export const isValidOffset = (offset: string): boolean =>
  offset === SENTINEL_OFFSET || isOffsetString(offset);

export const normalizeOffset = (offset: string): Offset =>
  offset === SENTINEL_OFFSET ? INITIAL_OFFSET : OffsetSchema.make(offset);

export const parseOffset = (offset: string): ParsedOffset | null => {
  if (!isOffsetString(offset)) {
    return null;
  }
  const [seqHex, posHex] = offset.split("_") as [string, string];
  return {
    seq: Number.parseInt(seqHex, 16),
    pos: Number.parseInt(posHex, 16),
  };
};

export const formatOffset = (seq: number, pos: number): Offset => {
  const seqHex = seq.toString(16).padStart(16, "0");
  const posHex = pos.toString(16).padStart(16, "0");
  return OffsetSchema.make(`${seqHex}_${posHex}`);
};

const CONVERSATION_BATCH_OFFSET_REGEX = /^\d+_(\d+)$/;
const CONVERSATION_OFFSET_COMPONENT_PAD = 16;
const CONVERSATION_ZERO_COMPONENT = "0".repeat(
  CONVERSATION_OFFSET_COMPONENT_PAD
);

/**
 * formats a zero-based batch sequence with the conversation adapter's decimal offset shape.
 */
export const formatConversationBatchOffset = (sequence: number): string => {
  if (sequence === -1) {
    return SENTINEL_OFFSET;
  }
  assertBatchSequence(sequence);
  return `${CONVERSATION_ZERO_COMPONENT}_${sequence.toString(10).padStart(CONVERSATION_OFFSET_COMPONENT_PAD, "0")}`;
};

/**
 * parses the conversation adapter's decimal offset shape, returning `-1` for the sentinel.
 */
export const parseConversationBatchOffset = (offset: string): number | null => {
  if (offset === SENTINEL_OFFSET) {
    return -1;
  }
  const match = CONVERSATION_BATCH_OFFSET_REGEX.exec(offset);
  if (match === null) {
    return null;
  }
  const parsed = Number.parseInt(match[1] as string, 10);
  return Number.isSafeInteger(parsed) ? parsed : null;
};

const assertBatchSequence = (sequence: number): void => {
  if (!Number.isSafeInteger(sequence) || sequence < 0) {
    throw new RangeError("batch sequence must be a non-negative safe integer");
  }
};

export const compareOffsets = (a: Offset, b: Offset): -1 | 0 | 1 => {
  const parsedA = parseOffset(a);
  const parsedB = parseOffset(b);

  if (!(parsedA && parsedB)) {
    return 0;
  }

  if (parsedA.seq !== parsedB.seq) {
    return parsedA.seq < parsedB.seq ? -1 : 1;
  }
  if (parsedA.pos !== parsedB.pos) {
    return parsedA.pos < parsedB.pos ? -1 : 1;
  }
  return 0;
};

export const offsetToBytePos = (offset: Offset): number => {
  const parsed = parseOffset(offset);
  return parsed ? parsed.pos : 0;
};

export const advanceOffset = (offset: Offset, byteCount: number): Offset => {
  const parsed = parseOffset(offset);
  if (!parsed) {
    return offset;
  }
  return formatOffset(parsed.seq, parsed.pos + byteCount);
};

export const incrementSeq = (offset: Offset): Offset => {
  const parsed = parseOffset(offset);
  if (!parsed) {
    return offset;
  }
  return formatOffset(parsed.seq + 1, parsed.pos);
};
