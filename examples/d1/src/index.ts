import {
  type ConversationRecord,
  type ConversationStreamStore,
  ConversationStreamStoreError,
} from "@flue/runtime/adapter";
import type {
  AppendPrecondition,
  ConversationStore,
  Offset,
} from "durable-cf-streams";
import {
  CACHE_CONTROL_HEADER,
  CONVERSATION_MAX_BATCH_STRING_LENGTH,
  calculateCursor,
  encodeBase64Data,
  HEAD_CACHE_CONTROL_VALUE,
  normalizeContentType,
  SSE_CACHE_CONTROL_VALUE,
  STREAM_CURSOR_HEADER,
  STREAM_OFFSET_HEADER,
  STREAM_SEQ_HEADER,
  STREAM_SSE_DATA_ENCODING_HEADER,
  STREAM_UP_TO_DATE_HEADER,
  streamErrorEventJson,
} from "durable-cf-streams";
import { createStrictD1Store, D1Store } from "durable-cf-streams/storage/d1";
import {
  conversationContractErrorResponse,
  createConversationContractStore,
  createTypedConversationContractStore,
  handleConversationContractRequest,
  UPSTREAM_CONVERSATION_STORE_CONTRACT_ROUTE_PREFIX,
} from "../../conversation-store-contract-routes.js";
import {
  CONVERSATION_SUBMISSION_CONTRACT_SCHEMA,
  conversationSubmissionAuthorizationQuery,
} from "../../conversation-submission-contract.js";
import {
  appendResponse,
  createAsyncQueue,
  createSqlSSEControlSender,
  createSSEWriter,
  handleSqlLongPollResponse,
  isReservedControlPath,
  isStreamClosedRequest,
  LIVE_WAIT_TIMEOUT_MS,
  mapError,
  parseExpectedIncarnation,
  parseForkOptions,
  parseProducerOptions,
  parseProducerRetryIdentity,
  parsePutContentType,
  parseTtlAndExpires,
  pumpSqlSSEStream,
  reservedControlResponse,
  resolveReadRequest,
  type SendSqlSSEControl,
  type SSEDataEncoding,
  streamMetadataHeaders,
  tailOffsetCacheHeaders,
  withProtocolHeaders,
} from "../../utils.js";

type Env = {
  STREAMS: DurableObjectNamespace;
  DB: D1Database;
};

const CONTRACT_MAX_BATCH_STRING_LENGTH = 256;
const CONTRACT_MAX_CHUNK_BYTES = 64;
const CONTRACT_MAX_ENCODED_BATCH_BYTES = CONTRACT_MAX_BATCH_STRING_LENGTH * 3;
const CONTRACT_MAX_READ_BYTES = 200;

export default {
  fetch(request: Request, env: Env): Promise<Response> {
    const id = env.STREAMS.idFromName("global");
    const stub = env.STREAMS.get(id);

    return stub.fetch(request);
  },
};

export class StreamDO implements DurableObject {
  private readonly store: D1Store;
  private readonly strictStore: D1Store;
  private readonly upstreamStrictStore: D1Store;
  private readonly conversationStore: ConversationStore<unknown>;
  private readonly upstreamConversationStore: ConversationStreamStore;
  private readonly db: D1Database;
  private readonly appendQueue = createAsyncQueue();
  private initialized = false;

  constructor(_state: DurableObjectState, env: Env) {
    this.db = env.DB;
    this.store = new D1Store(env.DB);
    this.strictStore = createStrictD1Store(env.DB, {
      maxAppendBytes: CONTRACT_MAX_ENCODED_BATCH_BYTES,
      maxChunkBytes: CONTRACT_MAX_CHUNK_BYTES,
      maxReadBytes: CONTRACT_MAX_READ_BYTES,
    });
    this.conversationStore = createConversationContractStore(this.strictStore, {
      maxBatchStringLength: CONTRACT_MAX_BATCH_STRING_LENGTH,
      createFailure: conversationStoreFailure,
      isFailure: isConversationStoreFailure,
      submissionPrecondition: d1SubmissionPrecondition,
    });
    this.upstreamStrictStore = createStrictD1Store(env.DB);
    this.upstreamConversationStore =
      createTypedConversationContractStore<ConversationRecord>(
        this.upstreamStrictStore,
        {
          maxBatchStringLength: CONVERSATION_MAX_BATCH_STRING_LENGTH,
          createFailure: conversationStoreFailure,
          isFailure: isConversationStoreFailure,
          submissionPrecondition: d1SubmissionPrecondition,
        }
      );
  }

  private async ensureInitialized(): Promise<void> {
    if (!this.initialized) {
      await this.store.initialize();
      await this.strictStore.initialize();
      await this.upstreamStrictStore.initialize();
      await this.db
        .prepare(
          "CREATE TABLE IF NOT EXISTS conversation_contract_blocked_submissions (submission_id TEXT PRIMARY KEY)"
        )
        .run();
      await this.db.prepare(CONVERSATION_SUBMISSION_CONTRACT_SCHEMA).run();
      this.initialized = true;
    }
  }

  private readonly blockSubmission = async (
    submissionId: string
  ): Promise<void> => {
    await this.db
      .prepare(
        "INSERT OR IGNORE INTO conversation_contract_blocked_submissions (submission_id) VALUES (?)"
      )
      .bind(submissionId)
      .run();
  };

  private readonly clearSubmissions = async (): Promise<void> => {
    await this.db.batch([
      this.db.prepare("DELETE FROM conversation_contract_submissions"),
      this.db.prepare("DELETE FROM conversation_contract_blocked_submissions"),
    ]);
  };

  private readonly submissionOperation = async (
    operation: string,
    args: readonly unknown[]
  ): Promise<unknown> => {
    switch (operation) {
      case "admitDirect": {
        const input = args[0] as {
          readonly agent: string;
          readonly id: string;
          readonly submissionId: string;
        };
        await this.db
          .prepare(
            `INSERT INTO conversation_contract_submissions
             (submission_id, agent_name, instance_id, status)
             VALUES (?, ?, ?, 'queued')
             ON CONFLICT(submission_id) DO NOTHING`
          )
          .bind(input.submissionId, input.agent, input.id)
          .run();
        return { submissionId: input.submissionId };
      }
      case "markSubmissionCanonicalReady": {
        const submissionId = args[0] as string;
        await this.db
          .prepare(
            "UPDATE conversation_contract_submissions SET canonical_ready = 1 WHERE submission_id = ? AND status = 'queued'"
          )
          .bind(submissionId)
          .run();
        return { submissionId };
      }
      case "claimSubmission": {
        const claim = args[0] as {
          readonly attemptId: string;
          readonly submissionId: string;
        };
        await this.db
          .prepare(
            "UPDATE conversation_contract_submissions SET status = 'running', attempt_id = ? WHERE submission_id = ? AND status = 'queued' AND canonical_ready = 1"
          )
          .bind(claim.attemptId, claim.submissionId)
          .run();
        return { submissionId: claim.submissionId, status: "running" };
      }
      case "reserveSubmissionSettlement": {
        const attempt = args[0] as {
          readonly attemptId: string;
          readonly submissionId: string;
        };
        const settlement = args[1] as {
          readonly record: unknown;
          readonly recordId: string;
        };
        await this.db
          .prepare(
            `UPDATE conversation_contract_submissions
             SET status = 'terminalizing', settlement_record_id = ?, settlement_record = ?
             WHERE submission_id = ? AND attempt_id = ? AND status = 'running'`
          )
          .bind(
            settlement.recordId,
            JSON.stringify(settlement.record),
            attempt.submissionId,
            attempt.attemptId
          )
          .run();
        return true;
      }
      case "claimJoinableSubmissions": {
        const host = args[0] as {
          readonly attemptId: string;
          readonly submissionId: string;
        };
        const agentName = args[1] as string;
        await this.db
          .prepare(
            `UPDATE conversation_contract_submissions
             SET status = 'joining', joined_into = ?, attempt_id = ?
             WHERE status = 'queued' AND canonical_ready = 1 AND agent_name = ?
             AND instance_id = (SELECT instance_id FROM conversation_contract_submissions WHERE submission_id = ?)
             AND submission_id <> ?`
          )
          .bind(
            host.submissionId,
            host.attemptId,
            agentName,
            host.submissionId,
            host.submissionId
          )
          .run();
        const rows = await this.db
          .prepare(
            "SELECT submission_id FROM conversation_contract_submissions WHERE joined_into = ? AND status = 'joining' ORDER BY submission_id"
          )
          .bind(host.submissionId)
          .all<{ readonly submission_id: string }>();
        return rows.results.map((row) => ({
          submissionId: row.submission_id,
          status: "joining",
        }));
      }
      case "finalizeJoinedSubmission": {
        const host = args[0] as { readonly submissionId: string };
        const deliveryId = args[1] as string;
        await this.db
          .prepare(
            "UPDATE conversation_contract_submissions SET status = 'joined' WHERE submission_id = ? AND joined_into = ? AND status = 'joining'"
          )
          .bind(deliveryId, host.submissionId)
          .run();
        return true;
      }
      default:
        throw new Error(
          `unsupported submission contract operation: ${operation}`
        );
    }
  };

  async fetch(request: Request): Promise<Response> {
    await this.ensureInitialized();

    const url = new URL(request.url);
    const path = url.pathname;

    try {
      if (isReservedControlPath(path)) {
        return withProtocolHeaders(reservedControlResponse());
      }
      const upstreamContractResponse = await handleConversationContractRequest(
        this.upstreamConversationStore,
        {
          clearSubmissions: this.clearSubmissions,
          deleteStream: (contractPath) =>
            this.upstreamStrictStore.delete(contractPath),
          submissionOperation: this.submissionOperation,
        },
        request,
        url,
        UPSTREAM_CONVERSATION_STORE_CONTRACT_ROUTE_PREFIX
      );
      if (upstreamContractResponse !== null) {
        return withProtocolHeaders(upstreamContractResponse);
      }
      const contractResponse = await handleConversationContractRequest(
        this.conversationStore,
        {
          blockSubmission: this.blockSubmission,
          clearSubmissions: this.clearSubmissions,
          submissionOperation: this.submissionOperation,
        },
        request,
        url
      );
      if (contractResponse !== null) {
        return withProtocolHeaders(contractResponse);
      }

      switch (request.method) {
        case "PUT":
          return withProtocolHeaders(await this.handlePut(path, request));
        case "POST":
          return withProtocolHeaders(await this.handlePost(path, request));
        case "GET":
          return withProtocolHeaders(await this.handleGet(path, url, request));
        case "HEAD":
          return withProtocolHeaders(await this.handleHead(path));
        case "DELETE":
          return withProtocolHeaders(await this.handleDelete(path));
        default:
          return withProtocolHeaders(
            new Response("Method Not Allowed", { status: 405 })
          );
      }
    } catch (error) {
      return withProtocolHeaders(
        conversationContractErrorResponse(error) ?? mapError(error)
      );
    }
  }

  private async handlePut(path: string, request: Request): Promise<Response> {
    const ttlResult = parseTtlAndExpires(request);
    if (!ttlResult.ok) {
      return ttlResult.error;
    }
    const forkResult = parseForkOptions(request);
    if (!forkResult.ok) {
      return forkResult.error;
    }
    const contentType = parsePutContentType(request, forkResult.forkedFrom);

    const body = await request.arrayBuffer();
    const data = new Uint8Array(body);

    const result = await this.store.put(path, {
      contentType,
      expectedIncarnation: parseExpectedIncarnation(request),
      ttlSeconds: ttlResult.ttlSeconds,
      expiresAt: ttlResult.expiresAt,
      data: data.length > 0 ? data : undefined,
      closed: isStreamClosedRequest(request),
      forkedFrom: forkResult.forkedFrom,
      forkOffset: forkResult.forkOffset,
      forkSubOffset: forkResult.forkSubOffset,
    });

    const status = result.created ? 201 : 200;
    const headers: Record<string, string> = {
      [STREAM_OFFSET_HEADER]: result.nextOffset,
      "Content-Type": result.contentType,
      ...streamMetadataHeaders(result),
    };
    if (result.created) {
      headers.Location = request.url.split("?")[0];
    }
    return new Response(null, { status, headers });
  }

  private async handlePost(path: string, request: Request): Promise<Response> {
    const contentType = request.headers.get("content-type");
    const body = await request.arrayBuffer();
    const data = new Uint8Array(body);
    const close = isStreamClosedRequest(request);

    if (data.length > 0 && !contentType) {
      return new Response("Content-Type header required", { status: 400 });
    }

    if (data.length === 0 && !close) {
      return new Response("Empty body not allowed", { status: 400 });
    }

    const seq = request.headers.get(STREAM_SEQ_HEADER) ?? undefined;
    const producer = parseProducerOptions(request);

    const result = await this.appendQueue(() =>
      this.store.append(path, data, {
        contentType:
          data.length > 0 && contentType
            ? normalizeContentType(contentType)
            : undefined,
        close,
        expectedIncarnation: parseExpectedIncarnation(request),
        producer,
        ...parseProducerRetryIdentity(request),
        seq,
      })
    );

    return appendResponse(result);
  }

  private async handleGet(
    path: string,
    url: URL,
    request: Request
  ): Promise<Response> {
    const cursorParam = url.searchParams.get("cursor");
    const ifNoneMatch = request.headers.get("if-none-match");

    const readRequest = await resolveReadRequest(
      this.store,
      path,
      url,
      request
    );
    if (!readRequest.ok) {
      return readRequest.error;
    }
    const { offset, isTail, liveMode } = readRequest;
    const expectedIncarnation = parseExpectedIncarnation(request);

    if (liveMode.mode === "sse" && offset !== undefined) {
      return this.handleSSE(
        path,
        offset,
        cursorParam ?? undefined,
        liveMode.encoding,
        expectedIncarnation
      );
    }
    if (liveMode.mode === "long-poll" && offset !== undefined) {
      return await this.handleLongPoll(
        path,
        offset,
        cursorParam ?? undefined,
        ifNoneMatch ?? undefined,
        expectedIncarnation
      );
    }

    return await this.handleSimpleGet(
      path,
      offset,
      ifNoneMatch,
      isTail,
      expectedIncarnation
    );
  }

  private async handleSimpleGet(
    path: string,
    offset: Offset | undefined,
    ifNoneMatch: string | null,
    isTailOffset: boolean,
    expectedIncarnation: ReturnType<typeof parseExpectedIncarnation>
  ): Promise<Response> {
    const result = await this.store.get(path, { offset, expectedIncarnation });

    if (ifNoneMatch && result.etag === ifNoneMatch) {
      return new Response(null, {
        status: 304,
        headers: {
          ETag: result.etag,
          [STREAM_OFFSET_HEADER]: result.nextOffset,
          [STREAM_CURSOR_HEADER]: result.cursor,
          [STREAM_UP_TO_DATE_HEADER]: result.upToDate ? "true" : "false",
          ...streamMetadataHeaders(result),
          ...tailOffsetCacheHeaders(isTailOffset),
        },
      });
    }

    const body = this.store.formatResponse(path, result.messages);

    return new Response(body, {
      status: 200,
      headers: {
        "Content-Type": result.contentType,
        ETag: result.etag,
        [STREAM_OFFSET_HEADER]: result.nextOffset,
        [STREAM_CURSOR_HEADER]: result.cursor,
        [STREAM_UP_TO_DATE_HEADER]: result.upToDate ? "true" : "false",
        ...streamMetadataHeaders(result),
        ...tailOffsetCacheHeaders(isTailOffset),
      },
    });
  }

  private handleSSE(
    path: string,
    offset: Offset,
    clientCursor?: string,
    encoding?: SSEDataEncoding,
    expectedIncarnation?: ReturnType<typeof parseExpectedIncarnation>
  ): Response {
    const state = {
      currentOffset: offset,
      cancelled: false,
      expectedIncarnation,
    };

    const stream = new ReadableStream({
      start: (controller) => {
        this.runSSELoop(path, state, clientCursor, encoding, controller);
      },
      cancel: () => {
        state.cancelled = true;
      },
    });

    return new Response(stream, {
      status: 200,
      headers: {
        "Content-Type": "text/event-stream",
        [CACHE_CONTROL_HEADER]: SSE_CACHE_CONTROL_VALUE,
        Connection: "keep-alive",
        [STREAM_CURSOR_HEADER]: calculateCursor(),
        ...(encoding === "base64"
          ? { [STREAM_SSE_DATA_ENCODING_HEADER]: encoding }
          : {}),
      },
    });
  }

  private async runSSELoop(
    path: string,
    state: {
      currentOffset: Offset;
      cancelled: boolean;
      expectedIncarnation?: ReturnType<typeof parseExpectedIncarnation>;
    },
    clientCursor: string | undefined,
    encoding: SSEDataEncoding | undefined,
    controller: ReadableStreamDefaultController<Uint8Array>
  ): Promise<void> {
    const sse = createSSEWriter(controller);
    const sendControl = createSqlSSEControlSender(sse, clientCursor);

    const sendData = (data: Uint8Array, _contentType: string) => {
      sse.send(
        "data",
        encoding === "base64"
          ? encodeBase64Data(data)
          : new TextDecoder().decode(data)
      );
    };

    const heartbeat = setInterval(() => {
      if (!state.cancelled) {
        sse.comment("heartbeat");
      }
    }, 15_000);

    try {
      await this.processSSEStream(path, state, sendControl, sendData);
    } catch (error) {
      if (!state.cancelled) {
        sse.send("error", streamErrorEventJson(error));
      }
    } finally {
      clearInterval(heartbeat);
      sse.flush();
      controller.close();
    }
  }

  private async processSSEStream(
    path: string,
    state: {
      currentOffset: Offset;
      cancelled: boolean;
      expectedIncarnation?: ReturnType<typeof parseExpectedIncarnation>;
    },
    sendControl: SendSqlSSEControl,
    sendData: (data: Uint8Array, contentType: string) => void
  ): Promise<void> {
    await pumpSqlSSEStream(
      this.store,
      path,
      state,
      LIVE_WAIT_TIMEOUT_MS,
      sendControl,
      sendData
    );
  }

  private async handleLongPoll(
    path: string,
    offset: Offset,
    clientCursor?: string,
    ifNoneMatch?: string,
    expectedIncarnation?: ReturnType<typeof parseExpectedIncarnation>
  ): Promise<Response> {
    return await handleSqlLongPollResponse(
      this.store,
      path,
      offset,
      clientCursor,
      ifNoneMatch,
      expectedIncarnation
    );
  }

  private async handleHead(path: string): Promise<Response> {
    const result = await this.store.head(path);

    if (!result) {
      return new Response(null, { status: 404 });
    }

    return new Response(null, {
      status: 200,
      headers: {
        "Content-Type": result.contentType,
        [CACHE_CONTROL_HEADER]: HEAD_CACHE_CONTROL_VALUE,
        ETag: result.etag,
        [STREAM_OFFSET_HEADER]: result.nextOffset,
        ...streamMetadataHeaders(result),
      },
    });
  }

  private async handleDelete(path: string): Promise<Response> {
    const head = await this.store.head(path);
    if (!head) {
      return new Response(`Stream not found: ${path}`, { status: 404 });
    }

    await this.store.delete(path);

    return new Response(null, { status: 204 });
  }
}

const d1SubmissionPrecondition = (
  input: Parameters<typeof conversationSubmissionAuthorizationQuery>[0]
): AppendPrecondition => {
  const query = conversationSubmissionAuthorizationQuery(input);
  return { kind: "d1-exists", existsSql: query.sql, bindings: query.bindings };
};

const conversationStoreFailure = (
  input: ConstructorParameters<typeof ConversationStreamStoreError>[0]
): Error => new ConversationStreamStoreError(input);

const isConversationStoreFailure = (error: unknown): boolean =>
  error instanceof ConversationStreamStoreError;
