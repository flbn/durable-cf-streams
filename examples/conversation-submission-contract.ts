import type {
  ConversationAppendAuthorizationInput,
  ProducerSubmission,
} from "durable-cf-streams";

export const CONVERSATION_SUBMISSION_CONTRACT_SCHEMA = `
  CREATE TABLE IF NOT EXISTS conversation_contract_submissions (
    submission_id TEXT PRIMARY KEY,
    agent_name TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    status TEXT NOT NULL,
    attempt_id TEXT,
    joined_into TEXT,
    settlement_record_id TEXT,
    settlement_record TEXT,
    canonical_ready INTEGER NOT NULL DEFAULT 0
  )
`;

export type ConversationSubmissionAuthorizationQuery = {
  readonly sql: string;
  readonly bindings: readonly unknown[];
};

/**
 * builds the admission predicate that must commit with a canonical append.
 * NOTE: this fixture mirrors the submission ownership, joined-delivery, terminalizing settlement, and full agent-instance fences exercised by the attributed contract suite.
 * NOTE: joined delivery ids cross the SQL boundary as one JSON array so authorization stays below Cloudflare's bound-parameter ceiling regardless of batch width.
 * Source: https://github.com/withastro/flue/blob/bf86b8726f5ba189844185fdbeca0e194344ded1/packages/runtime/src/runtime/conversation-stream-store.ts#L921-L1000
 */
export const conversationSubmissionAuthorizationQuery = (
  input: ConversationAppendAuthorizationInput<unknown> & {
    readonly submission: ProducerSubmission;
  }
): ConversationSubmissionAuthorizationQuery => {
  const ownedRecords = input.records.flatMap((record) => {
    if (typeof record !== "object" || record === null) {
      return [];
    }
    const value = record as {
      readonly attemptId?: unknown;
      readonly id?: unknown;
      readonly submissionId?: unknown;
      readonly type?: unknown;
    };
    return typeof value.submissionId === "string" &&
      typeof value.attemptId === "string"
      ? [value]
      : [];
  });
  const foreignSubmissionIds = [
    ...new Set(
      ownedRecords.flatMap((record) =>
        record.submissionId === input.submission.submissionId
          ? []
          : [record.submissionId as string]
      )
    ),
  ];
  const settlement = ownedRecords[0];
  const isExactSettlement =
    input.records.length === 1 &&
    ownedRecords.length === 1 &&
    settlement?.type === "submission_settled" &&
    typeof settlement.id === "string";
  return {
    sql: `SELECT 1 FROM conversation_contract_submissions AS host
      WHERE host.submission_id = ? AND host.attempt_id = ?
      AND host.agent_name = ? AND host.instance_id = ?
      AND (host.status = 'running' OR (
        host.status = 'terminalizing' AND ? = 1
        AND host.settlement_record_id = ? AND host.settlement_record = ?
      ))
      AND NOT EXISTS (
        SELECT 1 FROM json_each(?) AS requested_delivery
        WHERE NOT EXISTS (
          SELECT 1 FROM conversation_contract_submissions AS delivery
          WHERE delivery.submission_id = requested_delivery.value
          AND delivery.status IN ('joining', 'joined')
          AND delivery.joined_into = host.submission_id
        )
      )
      AND NOT EXISTS (SELECT 1 FROM conversation_contract_blocked_submissions AS blocked WHERE blocked.submission_id = host.submission_id)`,
    bindings: [
      input.submission.submissionId,
      input.submission.attemptId,
      input.identity.agentName,
      input.identity.instanceId,
      isExactSettlement ? 1 : 0,
      isExactSettlement ? settlement.id : null,
      isExactSettlement ? JSON.stringify(input.records[0]) : null,
      JSON.stringify(foreignSubmissionIds),
    ],
  };
};
