package com.flower.mysql.transactions;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.TransactionRollbackException;
import java.io.IOException;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

class GuardedTransactionsTest {
  @Test
  void aCommitAnsweredOrNeverSentIsAKnownRollback() {
    MySQLException deadlock = new MySQLException("deadlock", 1213, "40001");
    // The server answered the commit: it didn't commit. No answer: unknown.
    assertTrue(GuardedTransactions.isKnownRollback(deadlock));
    assertTrue(GuardedTransactions.isKnownRollback(new CompletionException(deadlock)));
    assertFalse(GuardedTransactions.isKnownRollback(new IOException("connection closed")));
    // Vert.x rolled back already, after a failed statement, and didn't send the commit
    assertTrue(GuardedTransactions.isKnownRollback(TransactionRollbackException.INSTANCE));
  }
}
