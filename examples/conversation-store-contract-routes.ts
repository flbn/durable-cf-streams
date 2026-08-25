import {
  type AppendPrecondition,
  type ConversationAppendAuthorizationInput,
  type ConversationFoldCheckpoint,
  type ConversationStore,
  type ConversationStoreFailureInput,
  type ConversationStreamIdentity,
  createConversationStore,
  type ProducerSubmission,
  type SqlStreamStore,
} from "durable-cf-streams";

export const CONVERSATION_STORE_CONTRACT_ROUTE_PREFIX =
  "/__conversation-store-contract/";
export const UPSTREAM_CONVERSATION_STORE_CONTRACT_ROUTE_PREFIX =
  "/__upstream-conversation-store-contract/";

export type ConversationStoreContractRouteOptions = {
  readonly maxBatchStringLength: number;
  readonly createFailure: (input: ConversationStoreFailureInput) => Error;
  readonly isFailure: (error: unknown) => boolean;
  readonly submissionPrecondition: (
    input: ConversationAppendAuthorizationInput<unknown> & {
      readonly submission: ProducerSubmission;
    }
  ) => AppendPrecondition;
  readonly submissionOperation?: (
    operation: string,
    args: readonly unknown[]
  ) => Promise<unknown>;
  readonly clearSubmissions?: () => Promise<void>;
  readonly blockSubmission?: (submissionId: string) => Promise<void>;
  readonly deleteStream?: (path: string) => Promise<void>;
};

type AppendRequest<Record> = {
  readonly producerId: string;
  readonly producerEpoch: number;
  readonly incarnation: string;
  readonly producerSequence: number;
  readonly submission?: ProducerSubmission;
  readonly records: readonly Record[];
};

type CreateRequest = {
  readonly identity: ConversationStreamIdentity;
};

type FoldCheckpointRequest = {
  readonly checkpoint: ConversationFoldCheckpoint;
};

export const createConversationContractStore = (
  store: SqlStreamStore,
  options: ConversationStoreContractRouteOptions
): ConversationStore<unknown> =>
  createTypedConversationContractStore(store, options);

export const createTypedConversationContractStore = <Record>(
  store: SqlStreamStore,
  options: ConversationStoreContractRouteOptions
): ConversationStore<Record> =>
  createConversationStore<Record>(store, {
    maxBatchStringLength: options.maxBatchStringLength,
    createFailure: options.createFailure,
    isFailure: options.isFailure,
    classifyAppend(input) {
      if (input.submission === undefined) {
        return { kind: "unowned" };
      }
      return {
        kind: "submission",
        submission: input.submission,
        precondition: options.submissionPrecondition({
          ...input,
          submission: input.submission,
        }),
      };
    },
  });

export const handleConversationContractRequest = async <Record>(
  store: ConversationStore<Record>,
  options: Pick<
    ConversationStoreContractRouteOptions,
    | "blockSubmission"
    | "clearSubmissions"
    | "deleteStream"
    | "submissionOperation"
  >,
  request: Request,
  url: URL,
  routePrefix = CONVERSATION_STORE_CONTRACT_ROUTE_PREFIX
): Promise<Response | null> => {
  if (!url.pathname.startsWith(routePrefix)) {
    return null;
  }

  const [action, ...pathParts] = url.pathname
    .slice(routePrefix.length)
    .split("/");
  const path = pathParts.join("/");
  const submissionResponse = await handleSubmissionContractRequest(
    action,
    path,
    options,
    request
  );
  if (submissionResponse !== null) {
    return submissionResponse;
  }

  switch (action) {
    case "delete": {
      await options.deleteStream?.(path);
      return new Response(null, { status: 204 });
    }
    case "create": {
      const { identity } = (await request.json()) as CreateRequest;
      await store.createStream(path, identity);
      return json({ ok: true }, 201);
    }
    case "acquire": {
      const { producerId } = (await request.json()) as {
        readonly producerId: string;
      };
      return json(await store.acquireProducer(path, producerId));
    }
    case "append": {
      const input = (await request.json()) as AppendRequest<Record>;
      return json(await store.append({ path, ...input }));
    }
    case "subscribe-append": {
      const input = (await request.json()) as AppendRequest<Record>;
      let calls = 0;
      const unsubscribe = store.subscribe(path, () => {
        calls += 1;
      });
      try {
        const result = await store.append({ path, ...input });
        return json({ result, calls });
      } finally {
        unsubscribe();
      }
    }
    case "read": {
      return json(
        await store.read(path, {
          offset: url.searchParams.get("offset") ?? undefined,
          limit: numberParam(url.searchParams.get("limit")),
        })
      );
    }
    case "meta": {
      return json(await store.getMeta(path));
    }
    case "put-fold-checkpoint": {
      if (store.putFoldCheckpoint === undefined) {
        return json({ error: "fold checkpoints are not supported" }, 501);
      }
      const { checkpoint } = (await request.json()) as FoldCheckpointRequest;
      await store.putFoldCheckpoint(path, checkpoint);
      return json({ ok: true });
    }
    case "get-fold-checkpoint": {
      if (store.getFoldCheckpoint === undefined) {
        return json({ error: "fold checkpoints are not supported" }, 501);
      }
      return json(
        await store.getFoldCheckpoint(path, {
          atOrBefore: url.searchParams.get("atOrBefore") ?? undefined,
        })
      );
    }
    case "block-submission": {
      const { submissionId } = (await request.json()) as {
        readonly submissionId: string;
      };
      await options.blockSubmission?.(submissionId);
      return json({ ok: true });
    }
    default:
      return json({ error: "unknown conversation store contract action" }, 404);
  }
};

const handleSubmissionContractRequest = async (
  action: string,
  operation: string,
  options: Pick<
    ConversationStoreContractRouteOptions,
    "clearSubmissions" | "submissionOperation"
  >,
  request: Request
): Promise<Response | null> => {
  if (action === "clear-submissions") {
    await options.clearSubmissions?.();
    return json({ ok: true });
  }
  if (action !== "submission") {
    return null;
  }
  if (options.submissionOperation === undefined) {
    return json({ error: "submission operations are not supported" }, 501);
  }
  const { args } = (await request.json()) as {
    readonly args: readonly unknown[];
  };
  return json(await options.submissionOperation(operation, args));
};

const numberParam = (value: string | null): number | undefined => {
  if (value === null) {
    return;
  }
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) ? parsed : undefined;
};

const json = (body: unknown, status = 200): Response =>
  new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });

/**
 * preserves the attributed contract error across the HTTP-only test transport.
 * Source: https://github.com/withastro/flue/blob/bf86b8726f5ba189844185fdbeca0e194344ded1/packages/runtime/src/errors.ts#L476-L486
 */
export const conversationContractErrorResponse = (
  error: unknown
): Response | null => {
  if (!isConversationContractFailure(error)) {
    return null;
  }
  return json(
    {
      type: error.type,
      operation: error.meta.operation,
      path: error.meta.path,
      reason: error.meta.reason,
    },
    error.meta.reason.startsWith("Payload too large") ? 413 : 409
  );
};

type ConversationContractFailure = Error & {
  readonly type: "conversation_stream_store_failure";
  readonly meta: ConversationStoreFailureInput;
};

const isConversationContractFailure = (
  error: unknown
): error is ConversationContractFailure =>
  error instanceof Error &&
  (error as { readonly type?: unknown }).type ===
    "conversation_stream_store_failure" &&
  typeof (error as { readonly meta?: unknown }).meta === "object" &&
  (error as { readonly meta?: unknown }).meta !== null;
