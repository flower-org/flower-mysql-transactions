package com.flower.mysql.transactions;

import java.time.Duration;
import javax.annotation.Nullable;

/**
 * One guarded transaction attempt: its outcome, its connection's disposition, which are independent, and where its
 * time went. An acknowledged COMMIT whose session then couldn't be cleaned up, nor its connection closed, is {@link
 * Outcome#COMMITTED} with {@link ConnectionDisposition#DISCARD_FAILED}: the work is durable, and a connection is
 * stuck outside the pool.
 *
 * <p>Durations are from a monotonic clock, and add up to the attempt's: {@code checkout}, then {@code body}, then
 * {@code commit}, then {@code cleanup}. A phase never reached is zero.
 *
 * <p>Components may be added in minor releases: read them through their accessors; don't construct the record or
 * deconstruct it with a record pattern, except in tests.
 *
 * <ul>
 *   <li>{@code operation}: the caller's label, from a small fixed set documented by each module, e.g. {@code
 *       store.save}: suitable as a metric label
 *   <li>{@code outcome}: the transaction's
 *   <li>{@code checkout}: waiting for a pooled connection
 *   <li>{@code body}: from the checkout to the end of the caller's statements: setting the session up, BEGIN, the
 *       guard's savepoint, and the caller's statements
 *   <li>{@code commit}: the guard's release and the COMMIT; zero if the attempt didn't get there
 *   <li>{@code failure}: the transaction's, as the caller gets it; null if it committed
 *   <li>{@code connection}: what became of the connection
 *   <li>{@code cleanup}: from the end of the body or the commit to the connection's disposition: after a failed body,
 *       the check for a hidden rollback and reading the reason, if any (see {@link
 *       GuardedTransactions#failAfterCheck}); a ROLLBACK if any, restoring autocommit, and giving the connection back
 *       or discarding it
 *   <li>{@code cleanupFailure}: why the session couldn't be cleaned up, so its connection was discarded; null if it
 *       was cleaned up, or the connection never acquired
 *   <li>{@code disposalFailure}: why giving the connection back ({@code RETURN_FAILED}) or discarding it ({@code
 *       DISCARD_FAILED}) failed; null otherwise. Kept apart from {@code cleanupFailure}, rather than suppressed in
 *       it: some exceptions, e.g. Vert.x's {@code MySQLException}, don't keep suppressed ones
 * </ul>
 */
public record TransactionEvent(
    String operation,
    Outcome outcome,
    Duration checkout,
    Duration body,
    Duration commit,
    @Nullable Throwable failure,
    ConnectionDisposition connection,
    Duration cleanup,
    @Nullable Throwable cleanupFailure,
    @Nullable Throwable disposalFailure) {

  /** What the transaction did. */
  public enum Outcome {
    /** The COMMIT was acknowledged. */
    COMMITTED,
    /**
     * Nothing committed: the body failed, or the database rolled it back and said so, e.g. a deadlock, or on Galera
     * a certification conflict, at the COMMIT.
     */
    ROLLED_BACK,
    /** Rolled back without the database saying so, and nothing committed: {@link HiddenRollbackException}. */
    HIDDEN_ROLLBACK,
    /** The COMMIT wasn't acknowledged: it may have committed. {@link CommitOutcomeUnknownException}. */
    OUTCOME_UNKNOWN,
    /** No connection, or the session couldn't be set up for the transaction: the caller's body never ran. */
    NOT_STARTED
  }

  /** What became of the attempt's connection. */
  public enum ConnectionDisposition {
    /** The checkout failed. */
    NOT_ACQUIRED,
    /** Cleaned up, and given back to the pool. */
    RETURNED,
    /**
     * Cleaned up, but giving it back to the pool failed, e.g. it had closed meanwhile. The transaction's outcome
     * stands.
     */
    RETURN_FAILED,
    /** Couldn't be cleaned up: its physical connection closed, so the server rolled back what was open. */
    DISCARDED,
    /**
     * Couldn't be cleaned up, nor its physical connection closed: kept out of the pool, its session as it was, until
     * it closes otherwise, e.g. by the idle timeout.
     */
    DISCARD_FAILED
  }
}
