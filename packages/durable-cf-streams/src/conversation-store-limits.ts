/**
 * limits shared with the conversation store adapter.
 * Source: https://github.com/withastro/flue/blob/bf86b8726f5ba189844185fdbeca0e194344ded1/packages/runtime/src/runtime/conversation-stream-store.ts
 */
export const CONVERSATION_MAX_BATCH_STRING_LENGTH = 12 * 1024 * 1024;
export const CONVERSATION_MAX_ENCODED_BATCH_BYTES =
  CONVERSATION_MAX_BATCH_STRING_LENGTH * 3;
