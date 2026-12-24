package com.flower.mysql.transactions;

/**
 * Told about each guarded transaction attempt ({@link GuardedTransactions#run}), once, after its outcome and its
 * connection's disposition are known: never between the guard's release and the COMMIT. One event per attempt: a
 * caller that retries reports its logical operation separately.
 *
 * <p>Called synchronously, on whatever thread completed the attempt, often a Vert.x event loop, which waits for it:
 * it must return quickly and never block. An exception it throws is caught and logged, at most once a minute, and
 * changes nothing: the caller gets the transaction's outcome as if there were no observer.
 */
public interface TransactionObserver {
  /** One attempt, ended. */
  default void onTransaction(TransactionEvent event) {}

  /** Observes nothing: the default. No event is built for it. */
  TransactionObserver NONE = new TransactionObserver() {};
}
