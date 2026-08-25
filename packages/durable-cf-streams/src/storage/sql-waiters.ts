import { Deferred, Effect } from "effect";
import type { Offset, StreamIncarnation, WaitResult } from "../types.js";

export type SqlWaiter = {
  readonly deferred: Deferred.Deferred<WaitResult>;
  readonly offset: Offset;
  readonly incarnation: StreamIncarnation;
};

type SqlWaiterList = {
  readonly add: (waiter: SqlWaiter) => void;
  readonly remove: (waiter: SqlWaiter) => void;
};

export const waitForSqlChange = (
  waiters: SqlWaiterList,
  offset: Offset,
  timeoutMs: number,
  incarnation: StreamIncarnation
): Promise<WaitResult> => {
  const effect = Effect.gen(function* () {
    const deferred = yield* Deferred.make<WaitResult>();
    const waiter: SqlWaiter = { deferred, offset, incarnation };
    waiters.add(waiter);

    const timeout = Effect.as(Effect.delay(Effect.void, timeoutMs), {
      messages: [],
      timedOut: true,
      incarnation,
    } satisfies WaitResult);

    const result = yield* Effect.race(Deferred.await(deferred), timeout);
    waiters.remove(waiter);

    return result;
  });

  return Effect.runPromise(effect);
};

export const notifyDeletedSqlWaiters = (
  waiters: readonly SqlWaiter[]
): void => {
  const effect = Effect.forEach(waiters, (waiter) =>
    Deferred.succeed(waiter.deferred, {
      messages: [],
      timedOut: false,
      incarnation: waiter.incarnation,
    })
  );
  Effect.runSync(effect);
};
