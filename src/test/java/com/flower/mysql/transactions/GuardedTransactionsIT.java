package com.flower.mysql.transactions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLConnection;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.PreparedStatement;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.Tuple;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.logging.Filter;
import java.util.logging.Logger;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * How a transaction's rollback can go unreported, with Vert.x's MySQL client, and nothing of Flower's: the database
 * behaviour {@link GuardedTransactions} guards against.
 *
 * <p>On Galera, a commit on one member rolls back a conflicting transaction open on another member, and that
 * member reports it to the client's next command, with error 1213. Reported to the COMMIT, it fails it. But
 * reported to a prepared statement's close, which has no reply, it's lost: the session is left outside any
 * transaction, the client's later statements each commit on their own, and its COMMIT succeeds, with nothing to
 * commit. Vert.x closes each prepared statement it doesn't cache right after running it. With its cache on, it closes
 * one only to make room for another, but that may be in a transaction too: the guard is needed either way.
 *
 * <p>The statements closed on purpose here are prepared with {@link SqlConnection#prepare}, which never uses the cache,
 * so these tests do the same with it on or off (see {@link TestDatabases#cachingStatements}).
 *
 * <p>The Galera tests need {@code FLOWER_GALERA_HOST_2} (see {@link TestDatabases}). The others check, on any
 * database, that {@link FaultProxy}'s {@link FaultProxy.Fault#HIDDEN_ROLLBACK} and {@link
 * FaultProxy.Fault#SILENT_ROLLBACK} do the same, so tests can reproduce it anywhere.
 *
 * <p>Then the guard ({@link GuardedTransactions#run}), against both: a hidden rollback fails the transaction, and
 * nothing of it commits; and its cleanup, when the session can't be cleaned up.
 *
 * <p>Uses {@link TestDatabases}' environment, and two tables of its own, {@code tx_it_row} and {@code
 * tx_it_insert}.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class GuardedTransactionsIT {
  private static final String ROW = "`tx_it_row`";
  private static final String INSERTED = "`tx_it_insert`";
  private static final String UPDATE = "UPDATE " + ROW + " SET v = ? WHERE id = 1";

  @Nullable private static Vertx vertx;
  @Nullable private static MySQLConnectOptions member1;

  @BeforeAll
  static void setUp() throws Exception {
    String host = System.getenv("FLOWER_MYSQL_HOST");
    assumeTrue(host != null, "FLOWER_MYSQL_HOST not set");
    vertx = Vertx.vertx();
    member1 = TestDatabases.cachingStatements(TestDatabases.connectOptions(host));
    SqlConnection conn = connect(member1);
    try {
      for (String table : new String[] {ROW, INSERTED}) {
        await(conn.query("DROP TABLE IF EXISTS " + table).execute());
      }
      await(conn.query("CREATE TABLE " + ROW + " (id INT PRIMARY KEY, v INT NOT NULL) ENGINE=InnoDB").execute());
      await(conn.query("CREATE TABLE " + INSERTED + " (id INT PRIMARY KEY) ENGINE=InnoDB").execute());
    } finally {
      await(conn.close());
    }
  }

  @AfterAll
  static void tearDown() throws Exception {
    if (vertx != null) {
      await(vertx.close());
    }
  }

  /** The row at 0, nothing inserted. */
  @BeforeEach
  void reset() throws Exception {
    SqlConnection conn = connect(member1());
    try {
      await(conn.query("DELETE FROM " + INSERTED).execute());
      await(conn.query("REPLACE INTO " + ROW + " VALUES (1, 0)").execute());
    } finally {
      await(conn.close());
    }
  }

  // ---------------- Galera ----------------

  /** Control: a conflict reported to the COMMIT fails it, with 1213. */
  @Test
  void onGaleraAConflictReportedToTheCommitFailsIt() throws Exception {
    MySQLConnectOptions member2 = member2();
    SqlConnection loser = connect(member2);
    try {
      awaitSeen(member2, 0, 0);
      Transaction tx = await(loser.begin());
      PreparedStatement update = await(loser.prepare(UPDATE));
      await(update.query().execute(Tuple.of(2)));

      conflictingCommitOnMember1(member2);
      ExecutionException e = assertThrows(ExecutionException.class, () -> await(tx.commit()));
      assertConflict(e);
      await(update.close());
    } finally {
      await(loser.close());
    }
    assertEquals(1, value(member2), "the winner's");
  }

  /** The conflict reported to the statement's close is lost: the COMMIT succeeds, and nothing of it committed. */
  @Test
  void onGaleraAConflictSwallowedByAStatementCloseLetsTheCommitSucceed() throws Exception {
    MySQLConnectOptions member2 = member2();
    SqlConnection loser = connect(member2);
    try {
      awaitSeen(member2, 0, 0);
      Transaction tx = await(loser.begin());
      PreparedStatement update = await(loser.prepare(UPDATE));
      await(update.query().execute(Tuple.of(2)));

      conflictingCommitOnMember1(member2);
      await(update.close());
      await(tx.commit());
    } finally {
      await(loser.close());
    }
    assertEquals(1, value(member2), "the winner's: the loser's update didn't commit, though its COMMIT succeeded");
  }

  /**
   * After the conflict is swallowed, the transaction's next statement runs on its own, and commits at once: before
   * the COMMIT, which then succeeds. The transaction committed in part.
   */
  @Test
  void onGaleraAfterASwallowedConflictLaterStatementsCommitOnTheirOwn() throws Exception {
    MySQLConnectOptions member2 = member2();
    SqlConnection loser = connect(member2);
    try {
      awaitSeen(member2, 0, 0);
      Transaction tx = await(loser.begin());
      PreparedStatement update = await(loser.prepare(UPDATE));
      await(update.query().execute(Tuple.of(2)));

      conflictingCommitOnMember1(member2);
      await(update.close());
      await(loser.preparedQuery("INSERT INTO " + INSERTED + " VALUES (?)").execute(Tuple.of(1)));
      assertEquals(1, inserted(member2), "committed already, before the COMMIT");
      await(tx.commit());
    } finally {
      await(loser.close());
    }
    assertEquals(1, value(member2), "the winner's");
    assertEquals(1, inserted(member2), "the loser's insert, committed without its update");
  }

  // ---------------- The proxy's faults, on any database ----------------

  /** As on Galera: after a hidden rollback, the next statement commits on its own, and the COMMIT succeeds. */
  @Test
  void theProxysHiddenRollbackLetsLaterStatementsCommitOnTheirOwn() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, "UPDATE " + ROW);
      SqlConnection client = connect(TestDatabases.proxied(direct, proxy));
      try {
        Transaction tx = await(client.begin());
        await(client.preparedQuery(UPDATE).execute(Tuple.of(2)));
        await(client.preparedQuery("INSERT INTO " + INSERTED + " VALUES (?)").execute(Tuple.of(1)));
        applied.get(30, TimeUnit.SECONDS);
        assertEquals(1, inserted(direct), "committed already, before the COMMIT");
        await(tx.commit());
      } finally {
        await(client.close());
      }
    }
    assertEquals(0, value(direct), "the update rolled back, though the COMMIT succeeded");
    assertEquals(1, inserted(direct), "the insert, committed without the update");
  }

  /** A silent rollback: the COMMIT succeeds, and nothing of the transaction committed. */
  @Test
  void theProxysSilentRollbackLetsTheCommitSucceedWithNothingCommitted() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.SILENT_ROLLBACK, "UPDATE " + ROW);
      SqlConnection client = connect(TestDatabases.proxied(direct, proxy));
      try {
        Transaction tx = await(client.begin());
        await(client.preparedQuery(UPDATE).execute(Tuple.of(2)));
        await(client.preparedQuery("INSERT INTO " + INSERTED + " VALUES (?)").execute(Tuple.of(1)));
        await(tx.commit());
        applied.get(30, TimeUnit.SECONDS);
      } finally {
        await(client.close());
      }
    }
    assertEquals(0, value(direct));
    assertEquals(0, inserted(direct));
  }

  // ---------------- The guard ----------------

  private static final String INSERT = "INSERT INTO " + INSERTED + " VALUES (?)";
  private static final String GUARD_RELEASE = "Q:RELEASE SAVEPOINT " + GuardedTransactions.GUARD;

  /** Updates the row to 2, then inserts 1: two statements, prepared and closed one after the other. */
  private static Future<Void> updateThenInsert(SqlConnection conn) {
    return conn.preparedQuery(UPDATE)
        .execute(Tuple.of(2))
        .compose(ignored -> conn.preparedQuery(INSERT).execute(Tuple.of(1)))
        .mapEmpty();
  }

  /** Undisturbed, both statements commit; the COMMIT comes right after the guard's release. */
  @Test
  void theGuardCommitsAnUndisturbedTransaction() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      Pool pool = onePool(TestDatabases.proxied(direct, proxy));
      RecordingObserver observer = new RecordingObserver();
      try {
        // With an observer: its wire order, asserted below, is the guard's own
        await(GuardedTransactions.run(pool, OPERATION, observer, GuardedTransactionsIT::updateThenInsert));
        assertAutocommit(pool);
      } finally {
        await(pool.close());
      }
      TransactionEvent event = observer.single();
      assertEquals(OPERATION, event.operation());
      assertEvent(event, TransactionEvent.Outcome.COMMITTED, TransactionEvent.ConnectionDisposition.RETURNED);
      assertNull(event.failure());
      assertNull(event.cleanupFailure());
      assertPositive(event.body(), event);
      assertPositive(event.commit(), event);
      List<String> commands = guardsCommands(proxy);
      assertEquals("Q:BEGIN", commands.get(1), commands.toString());
      assertEquals("Q:SAVEPOINT " + GuardedTransactions.GUARD, commands.get(2), commands.toString());
      int release = commands.indexOf(GUARD_RELEASE);
      assertEquals(
          List.of(GUARD_RELEASE, "Q:COMMIT", "Q:SET autocommit = 1"),
          commands.subList(release, release + 3),
          "nothing between the release and the COMMIT: " + commands);
    }
    assertEquals(2, value(direct));
    assertEquals(1, inserted(direct));
  }

  /**
   * A rollback hidden after the first statement: the second runs in a transaction of its own, autocommit being off,
   * and the guard's release finds its savepoint gone. The transaction fails with {@link HiddenRollbackException},
   * and nothing of it commits: neither the update, rolled back unseen, nor the insert, rolled back by the guard.
   */
  @Test
  void theGuardFailsATransactionRolledBackUnseenAndCommitsNothingOfIt() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, "UPDATE " + ROW);
      Pool pool = onePool(TestDatabases.proxied(direct, proxy));
      RecordingObserver observer = new RecordingObserver();
      try {
        ExecutionException e =
            assertThrows(
                ExecutionException.class,
                () ->
                    await(
                        GuardedTransactions.run(
                            pool, OPERATION, observer, GuardedTransactionsIT::updateThenInsert)));
        assertInstanceOf(HiddenRollbackException.class, e.getCause(), String.valueOf(e.getCause()));
        applied.get(30, TimeUnit.SECONDS);
        assertAutocommit(pool);
        TransactionEvent event = observer.single();
        assertEvent(
            event, TransactionEvent.Outcome.HIDDEN_ROLLBACK, TransactionEvent.ConnectionDisposition.RETURNED);
        assertSame(e.getCause(), event.failure());
        assertPositive(event.commit(), event);
      } finally {
        await(pool.close());
      }
      List<String> commands = guardsCommands(proxy);
      int release = commands.indexOf(GUARD_RELEASE);
      assertTrue(commands.indexOf("E:" + INSERT) < release, "the insert ran before the release: " + commands);
      List<String> after = commands.subList(release + 1, commands.size());
      assertTrue(after.contains("Q:ROLLBACK"), "rolled back after the release: " + commands);
      assertFalse(after.contains("Q:COMMIT"), "never committed: " + commands);
      assertEquals(
          "Q:SET autocommit = 1", after.get(after.size() - 1), "autocommit restored last: " + commands);
    }
    assertEquals(0, value(direct), "the update rolled back unseen");
    assertEquals(0, inserted(direct), "the insert after it rolled back by the guard: not committed on its own");
  }

  /**
   * A real swallowed conflict, on Galera: the transaction's update on member 2 is rolled back by a commit on member
   * 1, reported to its statement's close, then it inserts. The guard fails it, and commits nothing of it.
   */
  @Test
  void onGaleraTheGuardFailsATransactionWhoseConflictWasSwallowed() throws Exception {
    MySQLConnectOptions member2 = member2();
    awaitSeen(member2, 0, 0);
    Pool pool = onePool(member2);
    RecordingObserver observer = new RecordingObserver();
    try {
      ExecutionException e =
          assertThrows(
              ExecutionException.class,
              () ->
                  await(
                      GuardedTransactions.run(
                          pool, OPERATION, observer, conn -> swallowedConflictThenInsert(conn, member2))));
      assertInstanceOf(HiddenRollbackException.class, e.getCause(), String.valueOf(e.getCause()));
      assertAutocommit(pool);
      assertEvent(
          observer.single(),
          TransactionEvent.Outcome.HIDDEN_ROLLBACK,
          TransactionEvent.ConnectionDisposition.RETURNED);
    } finally {
      await(pool.close());
    }
    assertEquals(1, value(member2), "the winner's");
    assertEquals(0, inserted(member2), "nothing of the loser's committed");
  }

  /**
   * Updates the row to 2, with a statement kept open while member 1 commits a conflicting update, then closed:
   * the close swallows the conflict. Then inserts 1.
   */
  private static Future<Void> swallowedConflictThenInsert(SqlConnection conn, MySQLConnectOptions member2) {
    return conn.prepare(UPDATE)
        .compose(
            update ->
                update
                    .query()
                    .execute(Tuple.of(2))
                    .compose(ignored -> offEventLoop(() -> conflictingCommitOnMember1(member2)))
                    .compose(ignored -> update.close()))
        .compose(ignored -> conn.preparedQuery(INSERT).execute(Tuple.of(1)))
        .mapEmpty();
  }

  private static Future<Void> offEventLoop(Blocking work) {
    return Future.fromCompletionStage(
        CompletableFuture.runAsync(
            () -> {
              try {
                work.run();
              } catch (Exception e) {
                throw new CompletionException(e);
              }
            }));
  }

  private interface Blocking {
    void run() throws Exception;
  }

  /** The guarded transaction's commands, up to its connection's next use, {@link #assertAutocommit}'s query. */
  private static List<String> guardsCommands(FaultProxy proxy) {
    List<String> commands = proxy.forwardedFrom("SET autocommit = 0");
    int next = commands.indexOf("Q:" + AUTOCOMMIT);
    return next < 0 ? commands : commands.subList(0, next);
  }

  // ---------------- The guard's cleanup ----------------

  private static final String FAILURE = "the body's failure";

  /** Inserts 1, then fails. */
  private static Future<Void> insertThenFail(SqlConnection conn) {
    return conn.preparedQuery(INSERT)
        .execute(Tuple.of(1))
        .compose(ignored -> Future.failedFuture(new IllegalStateException(FAILURE)));
  }

  /**
   * The body fails, and the server rejects every ROLLBACK, its connection staying open: the guard never restores
   * autocommit, which would commit the insert outstanding, but discards the connection, and the server rolls it
   * back. The caller gets the body's failure; the pool's next connection is a new one, with autocommit.
   */
  @Test
  void aRollbackThatFailsDiscardsTheConnectionAndCommitsNothing() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      proxy.reject("ROLLBACK");
      Pool pool = onePool(TestDatabases.proxied(direct, proxy));
      RecordingObserver observer = new RecordingObserver();
      try {
        long before = connectionId(pool);
        ExecutionException e =
            assertThrows(
                ExecutionException.class,
                () ->
                    await(
                        GuardedTransactions.run(pool, OPERATION, observer, GuardedTransactionsIT::insertThenFail)));
        assertEquals(FAILURE, e.getCause().getMessage());
        TransactionEvent event = observer.single();
        assertEvent(event, TransactionEvent.Outcome.ROLLED_BACK, TransactionEvent.ConnectionDisposition.DISCARDED);
        assertSame(e.getCause(), event.failure());
        assertNotNull(event.cleanupFailure(), "the ROLLBACK's rejection");
        assertNull(event.disposalFailure());
        assertEquals(Duration.ZERO, event.commit(), "never got to the COMMIT");
        assertNotEquals(before, connectionId(pool), "the connection was discarded");
        assertAutocommit(pool);
      } finally {
        await(pool.close());
      }
      List<String> commands = guardsCommands(proxy);
      assertTrue(commands.contains("Q:" + FaultProxy.REJECTS + "ROLLBACK"), commands.toString());
      assertFalse(commands.contains("Q:SET autocommit = 1"), "autocommit never restored: " + commands);
    }
    assertEquals(0, inserted(direct), "the insert rolled back by the server, not committed by a restore");
  }

  /**
   * The transaction commits, and the server rejects restoring autocommit: the guard discards the connection, so the
   * pool never gives it out with autocommit off, and the caller gets the acknowledged COMMIT's success.
   */
  @Test
  void aRestoreThatFailsDiscardsTheConnectionAndKeepsTheCommit() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      proxy.reject("SET autocommit = 1");
      Pool pool = onePool(TestDatabases.proxied(direct, proxy));
      RecordingObserver observer = new RecordingObserver();
      try {
        long before = connectionId(pool);
        await(GuardedTransactions.run(pool, OPERATION, observer, GuardedTransactionsIT::updateThenInsert));
        TransactionEvent event = observer.single();
        assertEvent(event, TransactionEvent.Outcome.COMMITTED, TransactionEvent.ConnectionDisposition.DISCARDED);
        assertNull(event.failure());
        assertNotNull(event.cleanupFailure(), "the restore's rejection");
        assertNull(event.disposalFailure());
        assertNotEquals(before, connectionId(pool), "the connection was discarded");
        assertAutocommit(pool);
      } finally {
        await(pool.close());
      }
    }
    assertEquals(2, value(direct));
    assertEquals(1, inserted(direct));
  }

  /**
   * As {@link #aRollbackThatFailsDiscardsTheConnectionAndCommitsNothing}, and the physical connection can't be closed
   * either: it fails closed. The connection never goes back to the pool, so the pool of one has none to give, and
   * restoring autocommit is never tried: the insert stays outstanding, uncommitted, until the connection closes.
   */
  @Test
  void aConnectionThatCantBeDiscardedStaysOutOfThePool() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      proxy.reject("ROLLBACK");
      Pool pool =
          TestDatabases.pool()
              .with(new PoolOptions().setMaxSize(1).setConnectionTimeout(2).setConnectionTimeoutUnit(TimeUnit.SECONDS))
              .connectingTo(TestDatabases.proxied(direct, proxy))
              .using(Objects.requireNonNull(vertx))
              .build();
      RecordingObserver observer = new RecordingObserver();
      try {
        ExecutionException e =
            assertThrows(
                ExecutionException.class,
                () ->
                    await(
                        GuardedTransactions.run(
                            pool,
                            OPERATION,
                            observer,
                            GuardedTransactionsIT::insertThenFail,
                            conn -> Future.failedFuture(new IllegalStateException(CANT_CLOSE)))));
        assertEquals(FAILURE, e.getCause().getMessage());
        TransactionEvent event = observer.single();
        assertEvent(
            event, TransactionEvent.Outcome.ROLLED_BACK, TransactionEvent.ConnectionDisposition.DISCARD_FAILED);
        assertDiscardFailed(event);
        assertThrows(ExecutionException.class, () -> await(pool.getConnection()), "none to give");
        assertEquals(0, inserted(direct), "outstanding, not committed");
      } finally {
        await(pool.close());
      }
      assertFalse(guardsCommands(proxy).contains("Q:SET autocommit = 1"), "autocommit never restored");
    }
    assertEquals(0, inserted(direct), "rolled back by the server once the connection closed");
  }

  private static final String CANT_CLOSE = "can't close it";

  /**
   * The case operators most need to tell apart: the COMMIT is acknowledged, then neither the restore of autocommit
   * nor the close of the physical connection works. The caller gets the commit's success, the work is durable, and
   * the event says both: {@code COMMITTED}, with {@code DISCARD_FAILED}.
   */
  @Test
  void aCommitWhoseConnectionCantBeDiscardedIsCommittedWithDiscardFailed() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      proxy.reject("SET autocommit = 1");
      Pool pool = onePool(TestDatabases.proxied(direct, proxy));
      RecordingObserver observer = new RecordingObserver();
      try {
        await(
            GuardedTransactions.run(
                pool,
                OPERATION,
                observer,
                GuardedTransactionsIT::updateThenInsert,
                conn -> Future.failedFuture(new IllegalStateException(CANT_CLOSE))));
        TransactionEvent event = observer.single();
        assertEvent(
            event, TransactionEvent.Outcome.COMMITTED, TransactionEvent.ConnectionDisposition.DISCARD_FAILED);
        assertNull(event.failure());
        assertDiscardFailed(event);
      } finally {
        await(pool.close());
      }
    }
    assertEquals(2, value(direct), "committed");
    assertEquals(1, inserted(direct), "committed");
  }

  /** A COMMIT the server acknowledged, the reply lost: an unknown outcome, the dead connection discarded. */
  @Test
  void aLostCommitReplyIsAnUnknownOutcome() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.LOSE_COMMIT_REPLY, "UPDATE " + ROW);
      Pool pool = onePool(TestDatabases.proxied(direct, proxy));
      RecordingObserver observer = new RecordingObserver();
      try {
        ExecutionException e =
            assertThrows(
                ExecutionException.class,
                () ->
                    await(
                        GuardedTransactions.run(
                            pool, OPERATION, observer, GuardedTransactionsIT::updateThenInsert)));
        assertInstanceOf(CommitOutcomeUnknownException.class, e.getCause(), String.valueOf(e.getCause()));
        applied.get(30, TimeUnit.SECONDS);
        TransactionEvent event = observer.single();
        assertEvent(
            event, TransactionEvent.Outcome.OUTCOME_UNKNOWN, TransactionEvent.ConnectionDisposition.DISCARDED);
        assertSame(e.getCause(), event.failure());
        assertNotNull(event.cleanupFailure(), "the closed connection's");
        assertNull(event.disposalFailure(), "closing a closed connection succeeds");
      } finally {
        await(pool.close());
      }
    }
    assertEquals(2, value(direct), "committed, though the caller can't know it");
  }

  /** A body that fails, on a healthy connection: rolled back, and the connection given back. */
  @Test
  void aFailedBodyIsRolledBackAndItsConnectionReturned() throws Exception {
    Pool pool = onePool(member1());
    RecordingObserver observer = new RecordingObserver();
    try {
      ExecutionException e =
          assertThrows(
              ExecutionException.class,
              () ->
                  await(GuardedTransactions.run(pool, OPERATION, observer, GuardedTransactionsIT::insertThenFail)));
      TransactionEvent event = observer.single();
      assertEvent(event, TransactionEvent.Outcome.ROLLED_BACK, TransactionEvent.ConnectionDisposition.RETURNED);
      assertSame(e.getCause(), event.failure());
      assertNull(event.cleanupFailure());
      assertEquals(Duration.ZERO, event.commit());
    } finally {
      await(pool.close());
    }
    assertEquals(0, inserted(member1()));
  }

  /**
   * An observer that throws, on the guard's most delicate path, the commit: the transaction commits, the caller gets
   * its success, the connection goes back clean, and the wire order is the guard's own.
   */
  @Test
  void anObserverThatThrowsChangesNothing() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      Pool pool = onePool(TestDatabases.proxied(direct, proxy));
      TransactionObserver throwing =
          new TransactionObserver() {
            @Override
            public void onTransaction(TransactionEvent event) {
              throw new IllegalStateException("the observer's own failure");
            }
          };
      try {
        await(GuardedTransactions.run(pool, OPERATION, throwing, GuardedTransactionsIT::updateThenInsert));
        assertAutocommit(pool);
      } finally {
        await(pool.close());
      }
      List<String> commands = guardsCommands(proxy);
      int release = commands.indexOf(GUARD_RELEASE);
      assertEquals(
          List.of(GUARD_RELEASE, "Q:COMMIT", "Q:SET autocommit = 1"),
          commands.subList(release, release + 3),
          commands.toString());
    }
    assertEquals(2, value(direct));
    assertEquals(1, inserted(direct));
  }

  /**
   * The session cleaned up, but giving the connection back fails: {@code RETURN_FAILED}, with why, and the
   * acknowledged COMMIT stands, for the caller and in the database.
   */
  @Test
  void aConnectionThatCantBeGivenBackIsReturnFailedAndKeepsTheCommit() throws Exception {
    Pool pool = onePool(member1());
    RecordingObserver observer = new RecordingObserver();
    try {
      await(
          GuardedTransactions.run(
              pool,
              OPERATION,
              observer,
              GuardedTransactionsIT::updateThenInsert,
              PhysicalConnections::close,
              // Given back, but reported as failed: as when it closed meanwhile
              conn ->
                  conn.close().compose(ignored -> Future.failedFuture(new IllegalStateException(CANT_RETURN)))));
      TransactionEvent event = observer.single();
      assertEvent(event, TransactionEvent.Outcome.COMMITTED, TransactionEvent.ConnectionDisposition.RETURN_FAILED);
      assertNull(event.failure());
      assertNull(event.cleanupFailure(), "the session was cleaned up");
      Throwable returnFailure = event.disposalFailure();
      assertNotNull(returnFailure, event.toString());
      assertEquals(CANT_RETURN, returnFailure.getMessage());
    } finally {
      await(pool.close());
    }
    assertEquals(2, value(member1()));
    assertEquals(1, inserted(member1()));
  }

  private static final String CANT_RETURN = "can't give it back";

  /**
   * An observer that throws, and a logger that throws when its failure is logged: Codex's reproduction, where the
   * logger's failure reached the caller. The commit stands, and the caller gets its success.
   */
  @Test
  void anObserverThatThrowsWithALoggerThatThrowsChangesNothing() throws Exception {
    Logger logger = Logger.getLogger(GuardedTransactions.class.getName());
    Filter filter = logger.getFilter();
    logger.setFilter(
        record -> {
          throw new IllegalStateException("logger failed");
        });
    GuardedTransactions.logNextObserverFailure();
    Pool pool = onePool(member1());
    try {
      String result =
          await(
              GuardedTransactions.run(
                  pool,
                  OPERATION,
                  new TransactionObserver() {
                    @Override
                    public void onTransaction(TransactionEvent event) {
                      throw new IllegalStateException("the observer's own failure");
                    }
                  },
                  conn -> updateThenInsert(conn).map(ignored -> "committed")));
      assertEquals("committed", result);
    } finally {
      logger.setFilter(filter);
      await(pool.close());
    }
    assertEquals(2, value(member1()));
  }

  /**
   * After an acknowledged COMMIT, the restore of autocommit fails, so the connection must be discarded, and the
   * logger throws on the guard's warning, logged before the discard: the discard still happens, the observer gets
   * one event, and the caller the commit's success. Codex's reproduction, where the discard was skipped.
   */
  @Test
  void aLoggerThatThrowsBeforeADiscardDoesntSkipIt() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      proxy.reject("SET autocommit = 1");
      Pool pool = onePool(TestDatabases.proxied(direct, proxy));
      RecordingObserver observer = new RecordingObserver();
      try {
        long before = connectionId(pool);
        String result =
            withThrowingLogger(
                () ->
                    GuardedTransactions.run(
                        pool,
                        OPERATION,
                        observer,
                        conn -> updateThenInsert(conn).map(ignored -> "committed")));
        assertEquals("committed", result);
        TransactionEvent event = observer.single();
        assertEvent(event, TransactionEvent.Outcome.COMMITTED, TransactionEvent.ConnectionDisposition.DISCARDED);
        assertNotEquals(before, connectionId(pool), "the connection was discarded");
        assertAutocommit(pool);
      } finally {
        await(pool.close());
      }
    }
    assertEquals(2, value(direct));
    assertEquals(1, inserted(direct));
  }

  /**
   * As {@link #aLoggerThatThrowsBeforeADiscardDoesntSkipIt}, and the discard fails too, so the guard logs its severe
   * error, and the logger throws on that as well: the observer still gets one event, {@code DISCARD_FAILED}, and the
   * caller the commit's success. Codex's reproduction, where the event was lost, and the caller got a
   * NullPointerException.
   */
  @Test
  void aLoggerThatThrowsAfterAFailedDiscardLosesNothing() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      proxy.reject("SET autocommit = 1");
      Pool pool = onePool(TestDatabases.proxied(direct, proxy));
      RecordingObserver observer = new RecordingObserver();
      try {
        String result =
            withThrowingLogger(
                () ->
                    GuardedTransactions.run(
                        pool,
                        OPERATION,
                        observer,
                        conn -> updateThenInsert(conn).map(ignored -> "committed"),
                        conn -> Future.failedFuture(new IllegalStateException(CANT_CLOSE))));
        assertEquals("committed", result);
        TransactionEvent event = observer.single();
        assertEvent(
            event, TransactionEvent.Outcome.COMMITTED, TransactionEvent.ConnectionDisposition.DISCARD_FAILED);
        assertDiscardFailed(event);
      } finally {
        await(pool.close());
      }
    }
    assertEquals(2, value(direct));
    assertEquals(1, inserted(direct));
  }

  /** Runs {@code transaction} with the guard's logger throwing on every record, and awaits it. */
  private static <T> T withThrowingLogger(Supplier<Future<T>> transaction) throws Exception {
    Logger logger = Logger.getLogger(GuardedTransactions.class.getName());
    Filter filter = logger.getFilter();
    logger.setFilter(
        record -> {
          throw new IllegalStateException("logger failed");
        });
    try {
      return await(transaction.get());
    } finally {
      logger.setFilter(filter);
    }
  }

  private static final String OPERATION = "it.op";

  private static void assertEvent(
      TransactionEvent event,
      TransactionEvent.Outcome outcome,
      TransactionEvent.ConnectionDisposition connection) {
    assertEquals(outcome, event.outcome(), event.toString());
    assertEquals(connection, event.connection(), event.toString());
    for (Duration phase : List.of(event.checkout(), event.body(), event.commit(), event.cleanup())) {
      assertFalse(phase.isNegative(), event.toString());
    }
  }

  private static void assertPositive(Duration duration, TransactionEvent event) {
    assertTrue(duration.compareTo(Duration.ZERO) > 0, event.toString());
  }

  /** Both failures, each as it was: the session's cleanup's, and the discard's. */
  private static void assertDiscardFailed(TransactionEvent event) {
    assertNotNull(event.cleanupFailure(), event.toString());
    Throwable discard = event.disposalFailure();
    assertNotNull(discard, event.toString());
    assertEquals(CANT_CLOSE, discard.getMessage(), event.toString());
  }

  private static long connectionId(Pool pool) throws Exception {
    return await(pool.query("SELECT CONNECTION_ID()").execute()).iterator().next().getLong(0);
  }

  private static final String AUTOCOMMIT = "SELECT @@autocommit";

  /** The pool's connection is back to autocommit. */
  private static void assertAutocommit(Pool pool) throws Exception {
    assertEquals(1, await(pool.query(AUTOCOMMIT).execute()).iterator().next().getInteger(0));
  }

  /** A pool of one connection: each use reuses the last one's. */
  private static Pool onePool(MySQLConnectOptions options) {
    return TestDatabases.pool()
        .with(new PoolOptions().setMaxSize(1))
        .connectingTo(options)
        .using(Objects.requireNonNull(vertx))
        .build();
  }

  // ---------------- Helpers ----------------

  /**
   * Commits a conflicting update of the row on member 1, and waits until member 2 has applied it: by then the
   * loser's transaction there has been rolled back.
   */
  private static void conflictingCommitOnMember1(MySQLConnectOptions member2) throws Exception {
    SqlConnection winner = connect(member1());
    try {
      Transaction tx = await(winner.begin());
      await(winner.preparedQuery(UPDATE).execute(Tuple.of(1)));
      await(tx.commit());
    } finally {
      await(winner.close());
    }
    awaitSeen(member2, 1, -1);
  }

  /** Waits until {@code member} reads the row at {@code value}, and {@code inserted} rows, unless negative. */
  private static void awaitSeen(MySQLConnectOptions member, int value, int inserted) throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (value(member) != value || (inserted >= 0 && inserted(member) != inserted)) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("member " + member.getHost() + ":" + member.getPort() + " didn't catch up");
      }
      Thread.sleep(20);
    }
  }

  private static void assertConflict(ExecutionException e) {
    MySQLException error = assertInstanceOf(MySQLException.class, e.getCause(), String.valueOf(e.getCause()));
    assertEquals(1213, error.getErrorCode(), error.getMessage());
  }

  private static int value(MySQLConnectOptions member) throws Exception {
    return single(member, "SELECT v FROM " + ROW + " WHERE id = 1");
  }

  private static int inserted(MySQLConnectOptions member) throws Exception {
    return single(member, "SELECT COUNT(*) FROM " + INSERTED);
  }

  private static int single(MySQLConnectOptions member, String sql) throws Exception {
    SqlConnection conn = connect(member);
    try {
      return await(conn.query(sql).execute()).iterator().next().getInteger(0);
    } finally {
      await(conn.close());
    }
  }

  private static MySQLConnectOptions member1() {
    return Objects.requireNonNull(member1);
  }

  /** The second Galera member's options; skips the test unless {@code FLOWER_GALERA_HOST_2} is set. */
  private static MySQLConnectOptions member2() {
    String host2 = System.getenv("FLOWER_GALERA_HOST_2");
    assumeTrue(host2 != null, "FLOWER_GALERA_HOST_2 not set");
    String port2 = TestDatabases.env("FLOWER_GALERA_PORT_2", String.valueOf(member1().getPort()));
    return TestDatabases.cachingStatements(TestDatabases.connectOptions(host2)).setPort(Integer.parseInt(port2));
  }

  private static SqlConnection connect(MySQLConnectOptions options) throws Exception {
    return await(MySQLConnection.connect(Objects.requireNonNull(vertx), options));
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }
}
