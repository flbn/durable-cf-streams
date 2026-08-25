import {
  STREAM_FORK_OFFSET_HEADER,
  STREAM_FORKED_FROM_HEADER,
} from "durable-cf-streams";
import { describe, expect, it } from "vitest";

type ConversationStoreContractTestOptions = {
  readonly name: string;
  readonly config: { readonly baseUrl: string };
};

type ProducerClaim = {
  readonly producerId: string;
  readonly producerEpoch: number;
  readonly incarnation: string;
  readonly nextProducerSequence: number;
  readonly offset: string;
};

type AppendResult = {
  readonly offset: string;
};

type StreamIdentity = {
  readonly agentName: string;
  readonly instanceId: string;
};

type MetaResult = {
  readonly identity: StreamIdentity;
  readonly incarnation: string;
  readonly nextOffset: string;
  readonly producerId: string | null;
  readonly producerEpoch: number;
  readonly nextProducerSequence: number;
};

type ReadResult = {
  readonly batches: readonly {
    readonly offset: string;
    readonly records: readonly unknown[];
  }[];
  readonly nextOffset: string;
  readonly upToDate: boolean;
};

type FoldCheckpoint = {
  readonly offset: string;
  readonly incarnation: string;
  readonly formatVersion: number;
  readonly data: string;
};

const CONTRACT_MAX_BATCH_STRING_LENGTH = 256;
const CHECKPOINT_CHUNK_LENGTH = 512 * 1024;
const INITIAL_OFFSET = "0000000000000000_0000000000000000";
const encoder = new TextEncoder();

export function runConversationStoreContractTests(
  options: ConversationStoreContractTestOptions
): void {
  describe(`${options.name} conversation store contract`, () => {
    it("removes adapter metadata when a stream is deleted and recreated", async () => {
      const path = `/${streamPath()}`;
      const oldIdentity = identity();
      await create(options, path, oldIdentity);
      const claim = await acquire(options, path, "producer-a");
      const appended = await append(options, path, claim, 0, [
        { value: "old" },
      ]);
      await putFoldCheckpoint(options, path, {
        offset: appended.offset,
        incarnation: claim.incarnation,
        formatVersion: 1,
        data: JSON.stringify({ checkpoint: "old" }),
      });

      const deleted = await fetch(`${options.config.baseUrl}${path}`, {
        method: "DELETE",
      });
      expect(deleted.status).toBe(204);

      const newIdentity = identity();
      await create(options, path, newIdentity);
      await expect(meta(options, path)).resolves.toMatchObject({
        identity: newIdentity,
      });
      await expect(getFoldCheckpoint(options, path)).resolves.toBeNull();
    });

    it("hides checkpoints while a deleted stream is retained by a fork", async () => {
      const parent = `/${streamPath()}`;
      const child = `/${streamPath()}`;
      await create(options, parent);
      const claim = await acquire(options, parent, "producer-a");
      const appended = await append(options, parent, claim, 0, [
        { value: "parent" },
      ]);
      await putFoldCheckpoint(options, parent, {
        offset: appended.offset,
        incarnation: claim.incarnation,
        formatVersion: 1,
        data: JSON.stringify({ checkpoint: "parent" }),
      });
      const forked = await fetch(`${options.config.baseUrl}${child}`, {
        method: "PUT",
        headers: {
          "Content-Type": "application/octet-stream",
          [STREAM_FORKED_FROM_HEADER]: parent,
          [STREAM_FORK_OFFSET_HEADER]: INITIAL_OFFSET,
        },
      });
      expect(forked.status).toBe(201);

      const deleted = await fetch(`${options.config.baseUrl}${parent}`, {
        method: "DELETE",
      });
      expect(deleted.status).toBe(204);
      await expect(meta(options, parent)).resolves.toBeNull();
      await expect(read(options, parent, "-1")).resolves.toEqual({
        batches: [],
        nextOffset: "-1",
        upToDate: true,
      });
      await expect(getFoldCheckpoint(options, parent)).resolves.toBeNull();
      await expect(
        getFoldCheckpoint(options, parent, appended.offset)
      ).resolves.toBeNull();
    });

    it("uses stream batch offsets instead of producer sequence offsets", async () => {
      const path = streamPath();
      await create(options, path);
      const claim = await acquire(options, path, "producer-a");

      expect(claim.offset).toBe("-1");
      expect(claim.nextProducerSequence).toBe(0);
      await expect(
        append(options, path, claim, 0, [{ value: "first" }])
      ).resolves.toEqual({ offset: conversationOffset(0) });
      await expect(
        append(options, path, claim, 1, [{ value: "second" }])
      ).resolves.toEqual({ offset: conversationOffset(1) });
      await expect(
        append(options, path, claim, 0, [{ value: "first" }])
      ).resolves.toEqual({ offset: conversationOffset(0) });

      const firstWindow = await read(options, path, "-1", 1);
      expect(firstWindow).toEqual({
        batches: [
          { offset: conversationOffset(0), records: [{ value: "first" }] },
        ],
        nextOffset: conversationOffset(0),
        upToDate: false,
      });
      await expect(
        read(options, path, firstWindow.nextOffset)
      ).resolves.toEqual({
        batches: [
          { offset: conversationOffset(1), records: [{ value: "second" }] },
        ],
        nextOffset: conversationOffset(1),
        upToDate: true,
      });
    });

    it("resumes after a complete batch when the aggregate read window fills", async () => {
      const path = streamPath();
      await create(options, path);
      const claim = await acquire(options, path, "producer-a");
      const firstRecords = [{ value: "a".repeat(120) }];
      const secondRecords = [{ value: "b".repeat(120) }];
      await append(options, path, claim, 0, firstRecords);
      await append(options, path, claim, 1, secondRecords);

      const firstWindow = await read(options, path);
      expect(firstWindow).toEqual({
        batches: [{ offset: conversationOffset(0), records: firstRecords }],
        nextOffset: conversationOffset(0),
        upToDate: false,
      });
      await expect(
        read(options, path, firstWindow.nextOffset)
      ).resolves.toEqual({
        batches: [{ offset: conversationOffset(1), records: secondRecords }],
        nextOffset: conversationOffset(1),
        upToDate: true,
      });
    });

    it("keeps exact stream creation idempotent after appends", async () => {
      const path = streamPath();
      const streamIdentity = identity();
      await create(options, path, streamIdentity);
      const claim = await acquire(options, path, "producer-a");
      await append(options, path, claim, 0, [{ value: "existing" }]);

      await create(options, path, streamIdentity);
      await expect(read(options, path)).resolves.toMatchObject({
        batches: [{ records: [{ value: "existing" }] }],
      });
    });

    it("serializes racing producer acquisitions", async () => {
      const path = streamPath();
      await create(options, path);

      const claims = await Promise.all([
        acquire(options, path, "producer-a"),
        acquire(options, path, "producer-a"),
      ]);

      expect(claims.map((claim) => claim.producerEpoch).sort()).toEqual([1, 2]);
      await expect(meta(options, path)).resolves.toMatchObject({
        producerId: "producer-a",
        producerEpoch: 2,
        nextProducerSequence: 0,
      });
    });

    it("keeps submission retry identity exact", async () => {
      const path = streamPath();
      const streamIdentity = identity();
      await create(options, path, streamIdentity);
      const claim = await acquire(options, path, "producer-a");
      const submission = {
        submissionId: "submission-a",
        attemptId: "attempt-1",
      };
      await claimSubmission(options, streamIdentity, submission);

      await expect(
        append(options, path, claim, 0, [{ value: "owned" }], submission)
      ).resolves.toEqual({ offset: conversationOffset(0) });
      await expect(
        append(options, path, claim, 0, [{ value: "owned" }], submission)
      ).resolves.toEqual({ offset: conversationOffset(0) });
      const conflict = await appendResponse(
        options,
        path,
        claim,
        0,
        [{ value: "owned" }],
        { submissionId: "submission-a", attemptId: "attempt-2" }
      );

      expect(conflict.status).toBe(409);
    });

    it("returns exact duplicates before now-failing submission preconditions", async () => {
      const path = streamPath();
      const streamIdentity = identity();
      await create(options, path, streamIdentity);
      const claim = await acquire(options, path, "producer-a");
      const submission = {
        submissionId: `submission-${crypto.randomUUID()}`,
        attemptId: "attempt-1",
      };
      await claimSubmission(options, streamIdentity, submission);

      await expect(
        append(options, path, claim, 0, [{ value: "owned" }], submission)
      ).resolves.toEqual({ offset: conversationOffset(0) });
      await blockSubmission(options, path, submission.submissionId);
      await expect(
        append(options, path, claim, 0, [{ value: "owned" }], submission)
      ).resolves.toEqual({ offset: conversationOffset(0) });
      const blockedNewAppend = await appendResponse(
        options,
        path,
        claim,
        1,
        [{ value: "new" }],
        submission
      );
      expect(blockedNewAppend.status).toBe(409);
    });

    it("reads one spilled non-ascii batch back as one logical batch", async () => {
      const path = streamPath();
      await create(options, path);
      const claim = await acquire(options, path, "producer-a");
      const records = [{ value: "漢".repeat(90) }];
      const serialized = JSON.stringify(records);

      expect(serialized.length).toBeLessThan(CONTRACT_MAX_BATCH_STRING_LENGTH);
      expect(encoder.encode(serialized).length).toBeGreaterThan(
        CONTRACT_MAX_BATCH_STRING_LENGTH
      );
      await expect(append(options, path, claim, 0, records)).resolves.toEqual({
        offset: conversationOffset(0),
      });
      await expect(read(options, path)).resolves.toEqual({
        batches: [{ offset: conversationOffset(0), records }],
        nextOffset: conversationOffset(0),
        upToDate: true,
      });
    });

    it("rejects batches above the serialized string ceiling", async () => {
      const path = streamPath();
      await create(options, path);
      const claim = await acquire(options, path, "producer-a");
      const response = await appendResponse(options, path, claim, 0, [
        { value: "x".repeat(CONTRACT_MAX_BATCH_STRING_LENGTH) },
      ]);

      expect(response.status).toBe(413);
    });

    it("returns the public store failure for malformed incarnations", async () => {
      const path = streamPath();
      await create(options, path);
      const claim = await acquire(options, path, "producer-a");
      const response = await appendResponse(
        options,
        path,
        { ...claim, incarnation: "malformed" },
        0,
        [{ value: "invalid incarnation" }]
      );

      expect(response.status).toBe(409);
      await expect(response.json()).resolves.toMatchObject({
        type: "conversation_stream_store_failure",
        operation: "append",
        path,
        reason: "Invalid stream incarnation: malformed",
      });
    });

    it("notifies subscribers after committed appends", async () => {
      const path = streamPath();
      await create(options, path);
      const claim = await acquire(options, path, "producer-a");
      const response = await action(options, "subscribe-append", path, {
        method: "POST",
        body: JSON.stringify(appendBody(claim, 0, [{ value: "wake" }])),
      });

      expect(response.status).toBe(200);
      await expect(response.json()).resolves.toEqual({
        result: { offset: conversationOffset(0) },
        calls: 1,
      });
    });

    it("uses last-write-wins fold checkpoints with conversation offsets", async () => {
      const path = streamPath();
      await create(options, path);
      const claim = await acquire(options, path, "producer-a");
      const first = await append(options, path, claim, 0, [{ value: "first" }]);
      const second = await append(options, path, claim, 1, [
        { value: "second" },
      ]);
      const checkpointData = `${"a".repeat(CHECKPOINT_CHUNK_LENGTH - 1)}😀\uFEFF${"漢".repeat(1024)}`;
      await putFoldCheckpoint(options, path, {
        offset: second.offset,
        incarnation: claim.incarnation,
        formatVersion: 1,
        data: checkpointData,
      });
      await expect(getFoldCheckpoint(options, path)).resolves.toEqual({
        offset: second.offset,
        incarnation: claim.incarnation,
        formatVersion: 1,
        data: checkpointData,
      });
      const replacementData = JSON.stringify({ checkpoint: "first" });
      await putFoldCheckpoint(options, path, {
        offset: first.offset,
        incarnation: claim.incarnation,
        formatVersion: 1,
        data: replacementData,
      });
      await expect(getFoldCheckpoint(options, path)).resolves.toEqual({
        offset: first.offset,
        incarnation: claim.incarnation,
        formatVersion: 1,
        data: replacementData,
      });
      await expect(
        getFoldCheckpoint(options, path, first.offset)
      ).resolves.toMatchObject({ offset: first.offset });
      await expect(
        getFoldCheckpoint(options, path, second.offset)
      ).resolves.toMatchObject({ offset: first.offset });
      await expect(
        getFoldCheckpoint(options, path, conversationOffset(100))
      ).resolves.toMatchObject({ offset: first.offset });
    });
  });
}

async function create(
  options: ConversationStoreContractTestOptions,
  path: string,
  streamIdentity = identity()
): Promise<void> {
  const response = await createResponse(options, path, streamIdentity);
  expect(response.status).toBe(201);
}

async function createResponse(
  options: ConversationStoreContractTestOptions,
  path: string,
  streamIdentity: StreamIdentity
): Promise<Response> {
  return await action(options, "create", path, {
    method: "PUT",
    body: JSON.stringify({ identity: streamIdentity }),
  });
}

async function acquire(
  options: ConversationStoreContractTestOptions,
  path: string,
  producerId: string
): Promise<ProducerClaim> {
  const response = await action(options, "acquire", path, {
    method: "POST",
    body: JSON.stringify({ producerId }),
  });
  expect(response.status).toBe(200);
  return (await response.json()) as ProducerClaim;
}

async function append(
  options: ConversationStoreContractTestOptions,
  path: string,
  claim: ProducerClaim,
  producerSequence: number,
  records: readonly unknown[],
  submission?: { readonly submissionId: string; readonly attemptId: string }
): Promise<AppendResult> {
  const response = await appendResponse(
    options,
    path,
    claim,
    producerSequence,
    records,
    submission
  );
  expect(response.status).toBe(200);
  return (await response.json()) as AppendResult;
}

async function appendResponse(
  options: ConversationStoreContractTestOptions,
  path: string,
  claim: ProducerClaim,
  producerSequence: number,
  records: readonly unknown[],
  submission?: { readonly submissionId: string; readonly attemptId: string }
): Promise<Response> {
  return await action(options, "append", path, {
    method: "POST",
    body: JSON.stringify(
      appendBody(claim, producerSequence, records, submission)
    ),
  });
}

function appendBody(
  claim: ProducerClaim,
  producerSequence: number,
  records: readonly unknown[],
  submission?: { readonly submissionId: string; readonly attemptId: string }
) {
  return {
    producerId: claim.producerId,
    producerEpoch: claim.producerEpoch,
    incarnation: claim.incarnation,
    producerSequence,
    records,
    ...(submission === undefined ? {} : { submission }),
  };
}

async function read(
  options: ConversationStoreContractTestOptions,
  path: string,
  offset?: string,
  limit?: number
): Promise<ReadResult> {
  const searchParams = new URLSearchParams();
  if (offset !== undefined) {
    searchParams.set("offset", offset);
  }
  if (limit !== undefined) {
    searchParams.set("limit", String(limit));
  }
  const response = await fetch(
    `${options.config.baseUrl}${contractPath("read", path)}?${searchParams}`
  );
  expect(response.status).toBe(200);
  return (await response.json()) as ReadResult;
}

async function meta(
  options: ConversationStoreContractTestOptions,
  path: string
): Promise<MetaResult | null> {
  const response = await action(options, "meta", path);
  expect(response.status).toBe(200);
  return (await response.json()) as MetaResult | null;
}

async function blockSubmission(
  options: ConversationStoreContractTestOptions,
  path: string,
  submissionId: string
): Promise<void> {
  const response = await action(options, "block-submission", path, {
    method: "POST",
    body: JSON.stringify({ submissionId }),
  });
  expect(response.status).toBe(200);
}

async function claimSubmission(
  options: ConversationStoreContractTestOptions,
  streamIdentity: StreamIdentity,
  submission: { readonly submissionId: string; readonly attemptId: string }
): Promise<void> {
  const calls: readonly [string, readonly unknown[]][] = [
    [
      "admitDirect",
      [
        {
          kind: "direct",
          submissionId: submission.submissionId,
          agent: streamIdentity.agentName,
          id: streamIdentity.instanceId,
          message: { kind: "user", body: "contract" },
          acceptedAt: "2026-06-25T00:00:00.000Z",
        },
      ],
    ],
    ["markSubmissionCanonicalReady", [submission.submissionId]],
    [
      "claimSubmission",
      [
        {
          ...submission,
          ownerId: "contract",
          leaseExpiresAt: Date.now() + 30_000,
        },
      ],
    ],
  ];
  for (const [operation, args] of calls) {
    const response = await action(options, "submission", operation, {
      method: "POST",
      body: JSON.stringify({ args }),
    });
    expect(response.status).toBe(200);
  }
}

async function putFoldCheckpoint(
  options: ConversationStoreContractTestOptions,
  path: string,
  checkpoint: FoldCheckpoint
): Promise<void> {
  const response = await action(options, "put-fold-checkpoint", path, {
    method: "PUT",
    body: JSON.stringify({ checkpoint }),
  });
  if (response.status !== 200) {
    throw new Error(
      `fold checkpoint write failed (${response.status}): ${await response.text()}`
    );
  }
}

async function getFoldCheckpoint(
  options: ConversationStoreContractTestOptions,
  path: string,
  atOrBefore?: string
): Promise<FoldCheckpoint | null> {
  const searchParams = new URLSearchParams();
  if (atOrBefore !== undefined) {
    searchParams.set("atOrBefore", atOrBefore);
  }
  const response = await fetch(
    `${options.config.baseUrl}${contractPath("get-fold-checkpoint", path)}?${searchParams}`
  );
  expect(response.status).toBe(200);
  return (await response.json()) as FoldCheckpoint | null;
}

async function action(
  options: ConversationStoreContractTestOptions,
  name: string,
  path: string,
  init?: RequestInit
): Promise<Response> {
  return await fetch(`${options.config.baseUrl}${contractPath(name, path)}`, {
    headers: { "Content-Type": "application/json" },
    ...init,
  });
}

function contractPath(actionName: string, path: string): string {
  return `/__conversation-store-contract/${actionName}/${path}`;
}

function streamPath(): string {
  return `conversation-${crypto.randomUUID()}`;
}

function identity(): StreamIdentity {
  return {
    agentName: `agent-${crypto.randomUUID()}`,
    instanceId: `instance-${crypto.randomUUID()}`,
  };
}

function conversationOffset(sequence: number): string {
  return `0000000000000000_${sequence.toString(10).padStart(16, "0")}`;
}
