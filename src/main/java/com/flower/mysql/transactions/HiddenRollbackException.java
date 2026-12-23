package com.flower.mysql.transactions;

/**
 * A transaction was rolled back without the database reporting it: its guard's savepoint was gone at the end (see
 * {@link GuardedTransactions}). On Galera, a conflicting commit on another member rolls a transaction back, and the
 * error goes to the client's next command, which may be a prepared statement's close, without a reply. Nothing of
 * the transaction committed: like a conflict, error 1213, it may be retried.
 */
public class HiddenRollbackException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public HiddenRollbackException(Throwable cause) {
    super("The transaction was rolled back without the database reporting it: its guard's savepoint is gone", cause);
  }
}
