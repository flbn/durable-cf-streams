/**
 * runs the contract suite exported by the direct `@flue/runtime` test dependency.
 * Source: https://github.com/withastro/flue/blob/bf86b8726f5ba189844185fdbeca0e194344ded1/packages/runtime/src/test-utils/define-conversation-stream-store-contract-tests.ts
 */
import type {
  AgentSubmissionStore,
  ConversationStreamStore,
} from "@flue/runtime/adapter";
import { ConversationStreamStoreError } from "@flue/runtime/adapter";
import {
  type ConversationStreamStoreContractBackend,
  defineConversationStreamStoreContractTests,
} from "@flue/runtime/test-utils/conversation-stream";
import { UPSTREAM_CONVERSATION_STORE_CONTRACT_ROUTE_PREFIX } from "./conversation-store-contract-routes";

type UpstreamConversationStoreContractTestOptions = {
  readonly name: string;
  readonly config: { readonly baseUrl: string };
};

const CONTRACT_PATH = "agents/echo/contract";

export function runUpstreamConversationStoreContractTests(
  options: UpstreamConversationStoreContractTestOptions
): void {
  const backend: ConversationStreamStoreContractBackend = {
    create: () => ({
      stream: createHttpStore(options.config.baseUrl),
      submissionStore: createHttpSubmissionStore(options.config.baseUrl),
    }),
    async cleanup() {
      await request(options.config.baseUrl, "delete", CONTRACT_PATH, {
        method: "DELETE",
      });
      await request(options.config.baseUrl, "clear-submissions", "", {
        method: "POST",
      });
    },
  };

  defineConversationStreamStoreContractTests(
    `${options.name} upstream conversation store contract`,
    backend
  );
}

/**
 * transports the attributed submission-store contract to the same SQL owner as the stream append.
 * NOTE: the dynamic proxy keeps this fixture coupled to the public interface without reimplementing unrelated lifecycle methods that this contract never calls.
 */
function createHttpSubmissionStore(baseUrl: string): AgentSubmissionStore {
  return new Proxy({} as AgentSubmissionStore, {
    get(_target, property) {
      if (typeof property !== "string") {
        return;
      }
      return (...args: readonly unknown[]) =>
        requestJson(baseUrl, "submission", property, {
          method: "POST",
          body: JSON.stringify({ args }),
        });
    },
  });
}

function createHttpStore(baseUrl: string): ConversationStreamStore {
  return {
    async createStream(path, identity) {
      await request(baseUrl, "create", path, {
        method: "PUT",
        body: JSON.stringify({ identity }),
      });
    },
    async acquireProducer(path, producerId) {
      return await requestJson(baseUrl, "acquire", path, {
        method: "POST",
        body: JSON.stringify({ producerId }),
      });
    },
    async append(input) {
      return await requestJson(baseUrl, "append", input.path, {
        method: "POST",
        body: JSON.stringify(input),
      });
    },
    async read(path, options) {
      const search = new URLSearchParams();
      if (options?.offset !== undefined) {
        search.set("offset", options.offset);
      }
      if (options?.limit !== undefined) {
        search.set("limit", String(options.limit));
      }
      return await requestJson(baseUrl, "read", path, undefined, search);
    },
    async getMeta(path) {
      return await requestJson(baseUrl, "meta", path);
    },
    subscribe() {
      return () => undefined;
    },
    async putFoldCheckpoint(path, checkpoint) {
      await request(baseUrl, "put-fold-checkpoint", path, {
        method: "PUT",
        body: JSON.stringify({ checkpoint }),
      });
    },
    async getFoldCheckpoint(path, checkpointOptions) {
      const search = new URLSearchParams();
      if (checkpointOptions?.atOrBefore !== undefined) {
        search.set("atOrBefore", checkpointOptions.atOrBefore);
      }
      return await requestJson(
        baseUrl,
        "get-fold-checkpoint",
        path,
        undefined,
        search
      );
    },
  } satisfies ConversationStreamStore;
}

async function requestJson<Result>(
  baseUrl: string,
  action: string,
  path: string,
  init?: RequestInit,
  search?: URLSearchParams
): Promise<Result> {
  const response = await request(baseUrl, action, path, init, search);
  return (await response.json()) as Result;
}

async function request(
  baseUrl: string,
  action: string,
  path: string,
  init?: RequestInit,
  search?: URLSearchParams
): Promise<Response> {
  const suffix = search === undefined ? "" : `?${search.toString()}`;
  const response = await fetch(
    `${baseUrl}${UPSTREAM_CONVERSATION_STORE_CONTRACT_ROUTE_PREFIX}${action}/${path}${suffix}`,
    init
  );
  if (!response.ok) {
    if (response.headers.get("content-type")?.includes("application/json")) {
      const body = (await response.json()) as {
        readonly type?: string;
        readonly operation?: string;
        readonly path?: string;
        readonly reason?: string;
      };
      if (
        body.type === "conversation_stream_store_failure" &&
        body.operation !== undefined &&
        body.path !== undefined &&
        body.reason !== undefined
      ) {
        throw new ConversationStreamStoreError({
          operation: body.operation,
          path: body.path,
          reason: body.reason,
        });
      }
      throw new Error(
        `Upstream conversation store request failed (${response.status}): ${JSON.stringify(body)}`
      );
    }
    throw new Error(
      `Upstream conversation store request failed (${response.status}): ${await response.text()}`
    );
  }
  return response;
}
