package com.flower.mysql.transactions;

/**
 * A transaction's COMMIT wasn't acknowledged, e.g. the connection was lost: it may or may not have committed. Read
 * what it wrote to find out.
 */
public class CommitOutcomeUnknownException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public CommitOutcomeUnknownException(Throwable cause) {
    super("The commit's outcome is unknown: " + cause, cause);
  }
}
