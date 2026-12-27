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
import io.vertx.mysqlclient.MySQLSetOption;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.PreparedStatement;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.Tuple;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Function;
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
 * reported to a prepared statement's close, which has no reply, it depends on the member. PXC (8.4) loses it: the
 * session is left outside any transaction, the client's later statements each commit on their own, and its COMMIT
 * succeeds, with nothing to commit. MariaDB Galera (11.4) keeps it for the next command that has a reply, which fails
 * with it: nothing is hidden there. The tests of a swallowed conflict check whichever the member does ({@link
 * #swallowsConflicts}), and that nothing of the loser's commits either way. Vert.x closes each prepared statement it doesn't cache right after running it. With its cache on, it closes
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
 * <p>Uses {@link TestDatabases}' environment, and tables of its own: {@code tx_it_row}, {@code tx_it_insert}, and
 * {@code tx_it_child}, whose row references one of {@code tx_it_parent}.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class GuardedTransactionsIT {
  private static final String ROW = "`tx_it_row`";
  private static final String INSERTED = "`tx_it_insert`";
  private static final String PARENT = "`tx_it_parent`";
  private static final String CHILD = "`tx_it_child`";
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
      for (String table : new String[] {ROW, INSERTED, CHILD, PARENT}) {
        await(conn.query("DROP TABLE IF EXISTS " + table).execute());
      }
      await(conn.query("CREATE TABLE " + ROW + " (id INT PRIMARY KEY, v INT NOT NULL) ENGINE=InnoDB").execute());
      await(conn.query("CREATE TABLE " + INSERTED + " (id INT PRIMARY KEY) ENGINE=InnoDB").execute());
      await(conn.query("CREATE TABLE " + PARENT + " (id INT PRIMARY KEY) ENGINE=InnoDB").execute());
      await(
          conn.query(
                  "CREATE TABLE " + CHILD + " (id INT PRIMARY KEY, parent_id INT NOT NULL, FOREIGN KEY (parent_id)"
                      + " REFERENCES " + PARENT + " (id)) ENGINE=InnoDB")
              .execute());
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

  /** The row at 0, nothing inserted, a parent and its child. */
  @BeforeEach
  void reset() throws Exception {
    SqlConnection conn = connect(member1());
    try {
      await(conn.query("DELETE FROM " + INSERTED).execute());
      await(conn.query("INSERT IGNORE INTO " + PARENT + " VALUES (1)").execute());
      await(conn.query("INSERT IGNORE INTO " + CHILD + " VALUES (1, 1)").execute());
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

  /**
   * The conflict reported to the statement's close: on PXC it's lost, and the COMMIT succeeds, with nothing of it
   * committed. On MariaDB Galera, the COMMIT fails with it.
   */
  @Test
  void onGaleraAConflictSwallowedByAStatementCloseLetsTheCommitSucceed() throws Exception {
    MySQLConnectOptions member2 = member2();
    boolean swallows = swallowsConflicts(member2);
    SqlConnection loser = connect(member2);
    try {
      awaitSeen(member2, 0, 0);
      Transaction tx = await(loser.begin());
      PreparedStatement update = await(loser.prepare(UPDATE));
      await(update.query().execute(Tuple.of(2)));

      conflictingCommitOnMember1(member2);
      await(update.close());
      if (swallows) {
        await(tx.commit());
      } else {
        assertConflict(assertThrows(ExecutionException.class, () -> await(tx.commit())));
      }
    } finally {
      await(loser.close());
    }
    assertEquals(1, value(member2), "the winner's: the loser's update didn't commit, whatever its COMMIT said");
  }

  /**
   * After the conflict is swallowed, on PXC, the transaction's next statement runs on its own, and commits at once:
   * before the COMMIT, which then succeeds. The transaction committed in part. On MariaDB Galera, that statement
   * fails with the conflict, and nothing of the loser's commits.
   */
  @Test
  void onGaleraAfterASwallowedConflictLaterStatementsCommitOnTheirOwn() throws Exception {
    MySQLConnectOptions member2 = member2();
    boolean swallows = swallowsConflicts(member2);
    SqlConnection loser = connect(member2);
    try {
      awaitSeen(member2, 0, 0);
      Transaction tx = await(loser.begin());
      PreparedStatement update = await(loser.prepare(UPDATE));
      await(update.query().execute(Tuple.of(2)));

      conflictingCommitOnMember1(member2);
      await(update.close());
      Future<?> insert = loser.preparedQuery("INSERT INTO " + INSERTED + " VALUES (?)").execute(Tuple.of(1));
      if (swallows) {
        await(insert);
        assertEquals(1, inserted(member2), "committed already, before the COMMIT");
        await(tx.commit());
      } else {
        assertConflict(assertThrows(ExecutionException.class, () -> await(insert)));
      }
    } finally {
      await(loser.close());
    }
    assertEquals(1, value(member2), "the winner's");
    assertEquals(
        swallows ? 1 : 0,
        inserted(member2),
        swallows ? "the loser's insert, committed without its update" : "nothing of the loser's");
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
      // The COMMIT went with the release, in its query, and never ran as the release failed
      assertEquals("Q:COMMIT", commands.get(release + 1), commands.toString());
      List<String> after = commands.subList(release + 2, commands.size());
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
   * 1, reported to its statement's close, then it inserts. The guard fails it, and commits nothing of it: a hidden
   * rollback on PXC; on MariaDB Galera, the insert's own 1213, an ordinary rollback.
   */
  @Test
  void onGaleraTheGuardFailsATransactionWhoseConflictWasSwallowed() throws Exception {
    MySQLConnectOptions member2 = member2();
    boolean swallows = swallowsConflicts(member2);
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
      if (swallows) {
        assertInstanceOf(HiddenRollbackException.class, e.getCause(), String.valueOf(e.getCause()));
      } else {
        assertConflict(e);
      }
      assertAutocommit(pool);
      assertEvent(
          observer.single(),
          swallows ? TransactionEvent.Outcome.HIDDEN_ROLLBACK : TransactionEvent.Outcome.ROLLED_BACK,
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

  // ---------------- A body that fails ----------------

  private static final String DELETE_CHILD = "DELETE FROM " + CHILD + " WHERE id = ?";
  private static final String DELETE_PARENT = "DELETE FROM " + PARENT + " WHERE id = ?";
  private static final String GUARD_CHECK = "Q:ROLLBACK TO SAVEPOINT " + GuardedTransactions.GUARD;
  private static final int FOREIGN_KEY = 1451;

  /** As a node's cleanup deletes its row, then its lock. */
  private static Future<Void> deleteChildThenParent(SqlConnection conn) {
    return conn.preparedQuery(DELETE_CHILD)
        .execute(Tuple.of(1))
        .compose(ignored -> conn.preparedQuery(DELETE_PARENT).execute(Tuple.of(1)))
        .mapEmpty();
  }

  /**
   * A rollback hidden after the child's delete brings it back, so the parent's fails its foreign key, error 1451: a
   * consequence. The transaction fails with {@link HiddenRollbackException}, the 1451 suppressed in it.
   */
  @Test
  void aForeignKeyErrorAfterAHiddenRollbackIsReportedAsTheRollback() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, DELETE_CHILD);
      Pool pool = onePool(TestDatabases.proxied(direct, proxy));
      try {
        long before = connectionId(pool);
        assertForeignKeySuppressed(
            failure(
                pool,
                GuardedTransactionsIT::deleteChildThenParent,
                TransactionEvent.Outcome.HIDDEN_ROLLBACK));
        applied.get(30, TimeUnit.SECONDS);
        assertEquals(before, connectionId(pool), "the connection was given back");
        assertAutocommit(pool);
        // The same transaction, retried on the same connection, succeeds
        await(
            GuardedTransactions.run(
                pool,
                conn ->
                    deleteChildThenParent(conn)
                        .compose(ignored -> conn.query("INSERT INTO " + PARENT + " VALUES (1)").execute())
                        .compose(ignored -> conn.query("INSERT INTO " + CHILD + " VALUES (1, 1)").execute())));
      } finally {
        await(pool.close());
      }
      assertEquals(1, Collections.frequency(proxy.forwardedFrom("SET autocommit = 0"), GUARD_CHECK));
    }
    assertEquals(1, single(direct, "SELECT COUNT(*) FROM " + CHILD));
  }

  /** The control: without a rollback, a foreign key's error is itself, and what the body did is undone. */
  @Test
  void aGenuineForeignKeyErrorIsReportedAsItIs() throws Exception {
    Pool pool = onePool(member1());
    try {
      Throwable failure =
          failure(
              pool,
              conn ->
                  conn.preparedQuery(INSERT)
                      .execute(Tuple.of(1))
                      .compose(ignored -> conn.preparedQuery(DELETE_PARENT).execute(Tuple.of(1)))
                      .mapEmpty(),
              TransactionEvent.Outcome.ROLLED_BACK);
      assertCode(FOREIGN_KEY, failure);
      assertAutocommit(pool);
    } finally {
      await(pool.close());
    }
    assertEquals(0, inserted(member1()));
  }

  /** The check itself rejected: the body's own error, and the connection reusable. */
  @Test
  void aRejectedCheckLeavesTheBodysError() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      proxy.reject("ROLLBACK TO SAVEPOINT " + GuardedTransactions.GUARD);
      Pool pool = onePool(TestDatabases.proxied(direct, proxy));
      try {
        Throwable failure =
            failure(
                pool,
                conn -> conn.preparedQuery(DELETE_PARENT).execute(Tuple.of(1)).mapEmpty(),
                TransactionEvent.Outcome.ROLLED_BACK);
        assertCode(FOREIGN_KEY, failure);
        assertAutocommit(pool);
      } finally {
        await(pool.close());
      }
    }
  }

  /**
   * A lock wait that times out stays one, error 1205: with {@code innodb_rollback_on_timeout} the server rolls the
   * whole transaction back, guard included, so a check would call it a hidden rollback. Run it with the setting on
   * too: it's the server's, not the session's.
   */
  @Test
  void aLockWaitTimeoutStaysOne() throws Exception {
    Pool pool = onePool(member1());
    SqlConnection blocker = connect(member1());
    try {
      Transaction blocking = await(blocker.begin());
      await(blocker.preparedQuery(UPDATE).execute(Tuple.of(5)));
      Throwable failure =
          failure(
              pool,
              conn ->
                  conn.query("SET SESSION innodb_lock_wait_timeout = 1")
                      .execute()
                      .compose(ignored -> updateThenInsert(conn)),
              TransactionEvent.Outcome.ROLLED_BACK);
      assertCode(1205, failure);
      assertAutocommit(pool);
      await(blocking.rollback());
    } finally {
      await(blocker.close());
      await(pool.close());
    }
    assertEquals(0, value(member1()));
    assertEquals(0, inserted(member1()));
  }

  /** Inserts 1, then updates the row where it's at 2, which matches it only if the transaction set it. */
  private static Future<Void> insertThenUpdateNone(SqlConnection conn, AtomicBoolean diagnosed) {
    return conn.preparedQuery(INSERT)
        .execute(Tuple.of(1))
        .compose(
            ignored ->
                conn.preparedQuery("UPDATE " + ROW + " SET v = 3 WHERE id = 1 AND v = ?").execute(Tuple.of(2)))
        .compose(
            updated -> {
              assertEquals(0, updated.rowCount());
              return GuardedTransactions.failAfterCheck(
                  diagnosing -> {
                    diagnosed.set(true);
                    return diagnosing
                        .query("SELECT COUNT(*) FROM " + INSERTED)
                        .execute()
                        .map(rows -> new IllegalStateException("inserted " + rows.iterator().next().getInteger(0)));
                  });
            });
  }

  /** An update that matched no row: the reason is read once the body's insert is undone, and nothing commits. */
  @Test
  void theReasonIsReadWithTheBodysWritesUndone() throws Exception {
    Pool pool = onePool(member1());
    AtomicBoolean diagnosed = new AtomicBoolean();
    try {
      Throwable failure =
          failure(pool, conn -> insertThenUpdateNone(conn, diagnosed), TransactionEvent.Outcome.ROLLED_BACK);
      assertEquals("inserted 0", failure.getMessage());
      assertTrue(diagnosed.get());
      assertAutocommit(pool);
    } finally {
      await(pool.close());
    }
    assertEquals(0, inserted(member1()));
  }

  /**
   * A diagnosis that writes, against its contract, then every ROLLBACK rejected: its write is outstanding, after the
   * check, so the connection is discarded, autocommit never restored, and the server rolls it back.
   */
  @Test
  void aDiagnosisThatWritesCommitsNothingEvenIfTheRollbackFails() throws Exception {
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
                        GuardedTransactions.run(
                            pool,
                            OPERATION,
                            observer,
                            conn ->
                                GuardedTransactions.<Void>failAfterCheck(
                                    diagnosing ->
                                        diagnosing
                                            .preparedQuery(INSERT)
                                            .execute(Tuple.of(1))
                                            .map(ignored -> new IllegalStateException(FAILURE))))));
        assertEquals(FAILURE, e.getCause().getMessage());
        assertEvent(
            observer.single(),
            TransactionEvent.Outcome.ROLLED_BACK,
            TransactionEvent.ConnectionDisposition.DISCARDED);
        assertNotEquals(before, connectionId(pool), "the connection was discarded");
        assertAutocommit(pool);
      } finally {
        await(pool.close());
      }
      List<String> commands = guardsCommands(proxy);
      assertTrue(commands.contains("E:" + INSERT), "the diagnosis wrote: " + commands);
      assertFalse(commands.contains("Q:SET autocommit = 1"), "autocommit never restored: " + commands);
    }
    assertEquals(0, inserted(direct));
  }

  /** The update matched no row because of a hidden rollback: reported as that, without reading a reason. */
  @Test
  void noReasonIsReadAfterAHiddenRollback() throws Exception {
    MySQLConnectOptions direct = member1();
    AtomicBoolean diagnosed = new AtomicBoolean();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, UPDATE);
      Pool pool = onePool(TestDatabases.proxied(direct, proxy));
      try {
        Throwable failure =
            failure(
                pool,
                conn ->
                    conn.preparedQuery(UPDATE)
                        .execute(Tuple.of(2))
                        .compose(ignored -> insertThenUpdateNone(conn, diagnosed)),
                TransactionEvent.Outcome.HIDDEN_ROLLBACK);
        assertInstanceOf(HiddenRollbackException.class, failure, String.valueOf(failure));
        applied.get(30, TimeUnit.SECONDS);
        assertFalse(diagnosed.get(), "no reason read in another transaction");
        assertAutocommit(pool);
      } finally {
        await(pool.close());
      }
    }
    assertEquals(0, value(direct));
    assertEquals(0, inserted(direct));
  }

  /**
   * A real conflict on Galera, swallowed by a statement's close, then a foreign key's error as its consequence:
   * reported as a hidden rollback, on PXC. On MariaDB Galera, the delete fails with the conflict instead, an
   * ordinary rollback.
   */
  @Test
  void onGaleraAForeignKeyErrorAfterASwallowedConflictIsReportedAsTheRollback() throws Exception {
    MySQLConnectOptions member2 = member2();
    boolean swallows = swallowsConflicts(member2);
    awaitSeen(member2, 0, 0);
    Pool pool = onePool(member2);
    try {
      Throwable failure =
          failure(
              pool,
              conn ->
                  conn.prepare(UPDATE)
                      .compose(
                          update ->
                              update
                                  .query()
                                  .execute(Tuple.of(2))
                                  .compose(ignored -> conn.query("DELETE FROM " + CHILD + " WHERE id = 1").execute())
                                  .compose(ignored -> offEventLoop(() -> conflictingCommitOnMember1(member2)))
                                  .compose(ignored -> update.close()))
                      .compose(ignored -> conn.preparedQuery(DELETE_PARENT).execute(Tuple.of(1)))
                      .mapEmpty(),
              swallows ? TransactionEvent.Outcome.HIDDEN_ROLLBACK : TransactionEvent.Outcome.ROLLED_BACK);
      if (swallows) {
        assertForeignKeySuppressed(failure);
      } else {
        assertCode(1213, failure);
      }
      assertAutocommit(pool);
    } finally {
      await(pool.close());
    }
    assertEquals(1, value(member2), "the winner's");
    assertEquals(1, single(member2, "SELECT COUNT(*) FROM " + CHILD), "nothing of the loser's committed");
  }

  /**
   * A real conflict on Galera after a genuine error, still to be reported when the guard is checked: whichever way
   * the member answers the check, the transaction fails as one to retry, error 1213 or {@link
   * HiddenRollbackException}, not with the error, which a retry may not meet.
   */
  @Test
  void onGaleraAConflictStillToBeReportedIsFoundByTheCheck() throws Exception {
    assertPendingConflictFound(
        (conn, member2) ->
            conn.preparedQuery(INSERT)
                .execute(Tuple.of(1))
                .compose(ignored -> conn.preparedQuery(INSERT).execute(Tuple.of(1)))
                .recover(
                    duplicate ->
                        offEventLoop(() -> conflictingCommitOnMember1(member2))
                            .compose(ignored -> Future.failedFuture(duplicate)))
                .mapEmpty());
  }

  /**
   * A real conflict on Galera, still to be reported when the body fails without a database error: reported to the
   * cleanup's ROLLBACK, if anywhere, which the guard sends again. The connection is given back, with autocommit, not
   * discarded; nothing of the loser's commits. The benchmark's discards after a 1213 at cleanup, on PXC.
   */
  @Test
  void onGaleraAConflictReportedToTheCleanupKeepsTheConnection() throws Exception {
    MySQLConnectOptions member2 = member2();
    awaitSeen(member2, 0, 0);
    Pool pool = onePool(member2);
    RecordingObserver observer = new RecordingObserver();
    IllegalStateException refusal = new IllegalStateException("the body's own failure");
    try {
      long before = connectionId(pool);
      ExecutionException e =
          assertThrows(
              ExecutionException.class,
              () ->
                  await(
                      GuardedTransactions.run(
                          pool,
                          OPERATION,
                          observer,
                          conn ->
                              conn.preparedQuery(UPDATE)
                                  .execute(Tuple.of(2))
                                  .compose(ignored -> offEventLoop(() -> conflictingCommitOnMember1(member2)))
                                  .compose(ignored -> Future.<Void>failedFuture(refusal)))));
      assertSame(refusal, e.getCause());
      assertEvent(
          observer.single(),
          TransactionEvent.Outcome.ROLLED_BACK,
          TransactionEvent.ConnectionDisposition.RETURNED);
      // The same physical connection: autocommit alone would hold on a replacement too
      assertEquals(before, connectionId(pool), "the connection was given back, not discarded");
      assertAutocommit(pool);
    } finally {
      await(pool.close());
    }
    assertEquals(1, value(member2), "the winner's");
    assertEquals(0, inserted(member2), "nothing of the loser's committed");
  }

  /** As {@link #onGaleraAConflictStillToBeReportedIsFoundByTheCheck}, for a body whose reason is still to be read. */
  @Test
  void onGaleraNoReasonIsReadWithAConflictStillToBeReported() throws Exception {
    AtomicBoolean diagnosed = new AtomicBoolean();
    assertPendingConflictFound(
        (conn, member2) ->
            offEventLoop(() -> conflictingCommitOnMember1(member2))
                .compose(
                    ignored ->
                        GuardedTransactions.failAfterCheck(
                            diagnosing -> {
                              diagnosed.set(true);
                              return Future.succeededFuture(new IllegalStateException("diagnosed"));
                            })));
    assertFalse(diagnosed.get());
  }

  private static void assertPendingConflictFound(
      BiFunction<SqlConnection, MySQLConnectOptions, Future<Void>> afterUpdate) throws Exception {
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
                          pool,
                          OPERATION,
                          observer,
                          conn ->
                              conn.preparedQuery(UPDATE)
                                  .execute(Tuple.of(2))
                                  .compose(ignored -> afterUpdate.apply(conn, member2)))));
      if (!(e.getCause() instanceof HiddenRollbackException)) {
        assertConflict(e);
      }
      assertSame(e.getCause(), observer.single().failure());
      assertAutocommit(pool);
    } finally {
      await(pool.close());
    }
    assertEquals(1, value(member2), "the winner's");
    assertEquals(0, inserted(member2), "nothing of the loser's committed");
  }

  /** What the transaction running {@code body} fails with, observed once, its connection given back. */
  private static Throwable failure(
      Pool pool, Function<SqlConnection, Future<Void>> body, TransactionEvent.Outcome outcome) {
    RecordingObserver observer = new RecordingObserver();
    ExecutionException e =
        assertThrows(
            ExecutionException.class, () -> await(GuardedTransactions.run(pool, OPERATION, observer, body)));
    TransactionEvent event = observer.single();
    assertEvent(event, outcome, TransactionEvent.ConnectionDisposition.RETURNED);
    assertSame(e.getCause(), event.failure());
    return e.getCause();
  }

  private static void assertForeignKeySuppressed(Throwable failure) {
    assertInstanceOf(HiddenRollbackException.class, failure, String.valueOf(failure));
    assertEquals(1, failure.getSuppressed().length, "the body's own error");
    assertCode(FOREIGN_KEY, failure.getSuppressed()[0]);
  }

  private static void assertCode(int code, Throwable failure) {
    MySQLException error = assertInstanceOf(MySQLException.class, failure, String.valueOf(failure));
    assertEquals(code, error.getErrorCode(), error.getMessage());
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

  // ---------------- FIX-11: the epilogue, the release and the COMMIT in one query ----------------

  /**
   * The epilogue dropped before it reaches the server, or cut after the release's acknowledgement, the COMMIT never
   * run: unknown to the caller either way, and nothing committed.
   */
  @Test
  void anEpilogueCutBeforeItsCommitRanIsUnknownAndCommitsNothing() throws Exception {
    for (FaultProxy.Fault fault : List.of(FaultProxy.Fault.DROP_COMMIT, FaultProxy.Fault.CUT_BEFORE_COMMIT)) {
      MySQLConnectOptions direct = member1();
      try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
        CompletableFuture<Void> applied = proxy.arm(fault, "UPDATE " + ROW);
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
          assertInstanceOf(
              CommitOutcomeUnknownException.class, e.getCause(), fault + ": " + e.getCause());
          applied.get(30, TimeUnit.SECONDS);
          assertEvent(
              observer.single(),
              TransactionEvent.Outcome.OUTCOME_UNKNOWN,
              TransactionEvent.ConnectionDisposition.DISCARDED);
        } finally {
          await(pool.close());
        }
        List<String> commands = guardsCommands(proxy);
        assertEquals(
            fault == FaultProxy.Fault.CUT_BEFORE_COMMIT, commands.contains(GUARD_RELEASE), fault + ": " + commands);
        assertFalse(commands.contains("Q:COMMIT"), fault + ": " + commands);
      }
      assertEquals(0, value(direct), fault + ": nothing committed");
      assertEquals(0, inserted(direct), fault + ": nothing committed");
    }
  }

  /**
   * On Galera, member 1 commits a conflicting update while the guarded transaction on member 2 is between its update
   * and its epilogue. The conflict is reported to the epilogue, or swallowed and found by the release: a known
   * failure either way, never a success or an unknown, and nothing of the loser's committed.
   */
  @Test
  void onGaleraAConflictReportedToTheEpilogueIsAKnownFailure() throws Exception {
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
                          pool,
                          OPERATION,
                          observer,
                          conn ->
                              conn.preparedQuery(UPDATE)
                                  .execute(Tuple.of(2))
                                  .compose(ignored -> offEventLoop(() -> conflictingCommitOnMember1(member2))))));
      Throwable failure = e.getCause();
      assertFalse(failure instanceof CommitOutcomeUnknownException, String.valueOf(failure));
      assertTrue(
          failure instanceof HiddenRollbackException
              || (failure instanceof MySQLException && ((MySQLException) failure).getErrorCode() == 1213),
          String.valueOf(failure));
      assertAutocommit(pool);
      assertEquals(
          TransactionEvent.ConnectionDisposition.RETURNED, observer.single().connection(), observer.single().toString());
    } finally {
      await(pool.close());
    }
    assertEquals(1, value(member2), "the winner's");
  }

  // ---------------- FIX-11: the body's connection ----------------

  /**
   * The body writes, then closes its connection, uncommitted: the close is refused, and the transaction rolled back.
   * Its connection is given back clean, and reused: nothing it wrote committed, by a restore or anything after.
   */
  @Test
  void aBodyClosingItsConnectionCommitsNothingAndLeavesItClean() throws Exception {
    Pool pool = onePool(member1());
    RecordingObserver observer = new RecordingObserver();
    try {
      long before = connectionId(pool);
      ExecutionException e =
          assertThrows(
              ExecutionException.class,
              () ->
                  await(
                      GuardedTransactions.run(
                          pool,
                          OPERATION,
                          observer,
                          conn ->
                              updateThenInsert(conn)
                                  .compose(ignored -> conn.close().recover(error -> Future.succeededFuture())))));
      assertInstanceOf(IllegalStateException.class, e.getCause(), String.valueOf(e.getCause()));
      assertEvent(
          observer.single(), TransactionEvent.Outcome.ROLLED_BACK, TransactionEvent.ConnectionDisposition.RETURNED);
      assertEquals(before, connectionId(pool), "given back, and reused");
      assertAutocommit(pool);
    } finally {
      await(pool.close());
    }
    assertEquals(0, value(member1()), "nothing committed");
    assertEquals(0, inserted(member1()), "nothing committed");
  }

  /**
   * Failures of every kind, over and over, on one connection, then a commit: each time given back clean, never
   * discarded, its body's connection no longer in a transaction; only the last commits.
   */
  @Test
  void repeatedFailuresLeaveTheConnectionClean() throws Exception {
    Pool pool = onePool(member1());
    RecordingObserver observer = new RecordingObserver();
    List<SqlConnection> bodies = new ArrayList<>();
    List<Function<SqlConnection, Future<Void>>> failing =
        List.of(
            GuardedTransactionsIT::insertThenFail,
            conn -> updateThenInsert(conn).compose(ignored -> conn.query("SELECT * FROM no_such_table").execute())
                .mapEmpty(),
            conn -> {
              throw new IllegalStateException("thrown");
            },
            conn -> updateThenInsert(conn).compose(ignored -> conn.close().recover(error -> Future.succeededFuture())));
    try {
      long before = connectionId(pool);
      for (int round = 0; round < 20; round++) {
        Function<SqlConnection, Future<Void>> each = failing.get(round % failing.size());
        assertThrows(
            ExecutionException.class,
            () ->
                await(
                    GuardedTransactions.run(
                        pool,
                        OPERATION,
                        observer,
                        conn -> {
                          bodies.add(conn);
                          return each.apply(conn);
                        })));
        assertEquals(0, inserted(member1()), "round " + round);
      }
      await(GuardedTransactions.run(pool, OPERATION, observer, GuardedTransactionsIT::updateThenInsert));
      for (TransactionEvent event : observer.events()) {
        assertEquals(TransactionEvent.ConnectionDisposition.RETURNED, event.connection(), event.toString());
      }
      for (SqlConnection body : bodies) {
        assertFalse(GuardedTransactions.inTransaction(body));
      }
      assertEquals(before, connectionId(pool), "the one connection throughout");
      assertAutocommit(pool);
    } finally {
      await(pool.close());
    }
    assertEquals(2, value(member1()));
    assertEquals(1, inserted(member1()));
  }

  /** A connection with autocommit off, outside the guard, isn't in a transaction anyone will end. */
  @Test
  void anUnguardedConnectionWithAutocommitOffIsntInATransaction() throws Exception {
    SqlConnection conn = connect(member1());
    try {
      await(conn.query("SET autocommit = 0").execute());
      assertFalse(GuardedTransactions.inTransaction(conn));
      await(conn.query("ROLLBACK").execute());
    } finally {
      await(conn.close());
    }
  }

  /**
   * A connection that doesn't allow several statements a query: the prologue fails as a whole, the body never runs,
   * and the cleanup fails too, so the connection is discarded. The pool's next is a new one, with autocommit.
   */
  @Test
  void withoutSeveralStatementsAQueryTheBodyNeverRunsAndTheConnectionIsDiscarded() throws Exception {
    Pool pool = onePool(member1());
    RecordingObserver observer = new RecordingObserver();
    try {
      SqlConnection conn = await(pool.getConnection());
      long before;
      try {
        await(MySQLConnection.cast(conn).setOption(MySQLSetOption.MYSQL_OPTION_MULTI_STATEMENTS_OFF));
        before = await(conn.query("SELECT CONNECTION_ID()").execute()).iterator().next().getLong(0);
      } finally {
        await(conn.close());
      }
      AtomicBoolean ran = new AtomicBoolean();
      ExecutionException e =
          assertThrows(
              ExecutionException.class,
              () ->
                  await(
                      GuardedTransactions.run(
                          pool,
                          OPERATION,
                          observer,
                          body -> {
                            ran.set(true);
                            return updateThenInsert(body);
                          })));
      assertInstanceOf(MySQLException.class, e.getCause(), String.valueOf(e.getCause()));
      assertFalse(ran.get(), "the body never ran");
      assertEvent(
          observer.single(), TransactionEvent.Outcome.NOT_STARTED, TransactionEvent.ConnectionDisposition.DISCARDED);
      assertNotEquals(before, connectionId(pool), "the connection was discarded");
      assertAutocommit(pool);
    } finally {
      await(pool.close());
    }
    assertEquals(0, value(member1()));
    assertEquals(0, inserted(member1()));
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

  /**
   * Whether the member loses a conflict reported to a statement's close, as PXC does. MariaDB Galera keeps it for the
   * next command that has a reply. Told by the server, not by trying: a test of a swallowed conflict then checks
   * exactly what its server does, and one that stopped swallowing would be seen.
   */
  private static boolean swallowsConflicts(MySQLConnectOptions member) throws Exception {
    SqlConnection conn = connect(member);
    try {
      String version = await(conn.query("SELECT VERSION()").execute()).iterator().next().getString(0);
      return !version.contains("MariaDB");
    } finally {
      await(conn.close());
    }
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
