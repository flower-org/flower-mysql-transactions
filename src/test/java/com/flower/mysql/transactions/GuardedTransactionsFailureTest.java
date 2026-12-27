package com.flower.mysql.transactions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetSocket;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Query;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * What a transaction whose body failed fails with, and what's sent to find out, against a server that answers each
 * query as told. {@link GuardedTransactionsIT} has the same on real databases.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class GuardedTransactionsFailureTest {
  private static final String BODY = "BODY";
  private static final String READ = "READ WHY";
  private static final String GUARD = "SAVEPOINT flower_tx_guard";
  private static final String CHECK = "ROLLBACK TO SAVEPOINT flower_tx_guard";
  private static final int FOREIGN_KEY = 1451;
  /** Closes the connection instead of answering. */
  private static final int CUT = -1;

  /** The queries answered with an error, by its code; every other gets an OK. */
  private final Map<String, Integer> errors = new ConcurrentHashMap<>();
  /** As {@link #errors}, the first time only. */
  private final Map<String, Integer> errorsOnce = new ConcurrentHashMap<>();
  private final List<String> queries = new CopyOnWriteArrayList<>();
  /** Each query as sent: one round trip each. */
  private final List<String> packets = new CopyOnWriteArrayList<>();
  /** Answered after a while: e.g. a statement still executing when the body ends. */
  private static final String SLOW = "SLOW";
  private RecordingObserver observer = new RecordingObserver();
  private Vertx vertx;
  private Pool pool;

  @BeforeEach
  void setUp() throws Exception {
    vertx = Vertx.vertx();
    NetServer server = await(FakeMySqlServer.listen(vertx, this::answer));
    pool =
        TestDatabases.pool()
            .with(new PoolOptions().setMaxSize(1))
            .connectingTo(
                new MySQLConnectOptions()
                    .setHost("127.0.0.1")
                    .setPort(server.actualPort())
                    .setUser("user")
                    .setPassword(""))
            .using(vertx)
            .build();
  }

  @AfterEach
  void tearDown() throws Exception {
    await(vertx.close());
  }

  /**
   * Answers each statement of a query in turn, as MySQL does a query of several: an OK each, every one but the last
   * saying more results follow, until one fails, which ends the query.
   */
  private void answer(NetSocket socket, Buffer command) {
    if (command.getByte(0) == 0x01) {
      socket.close();
      return;
    }
    String sql = command.getString(1, command.length());
    if (command.getByte(0) != 0x03) {
      FakeMySqlServer.ok(socket, 1);
      return;
    }
    packets.add(sql);
    List<String> statements = FakeMySqlServer.statements(sql);
    if (statements.equals(List.of(SLOW))) {
      queries.add(SLOW);
      vertx.setTimer(300, id -> FakeMySqlServer.ok(socket, 1));
      return;
    }
    for (int i = 0; i < statements.size(); i++) {
      String statement = statements.get(i);
      queries.add(statement);
      Integer once = errorsOnce.remove(statement);
      int error = once != null ? once : errors.getOrDefault(statement, 0);
      if (error == CUT) {
        socket.close();
        return;
      }
      if (error != 0) {
        FakeMySqlServer.error(socket, i + 1, error, statement + " failed");
        return;
      }
      FakeMySqlServer.ok(socket, i + 1, i < statements.size() - 1);
    }
  }

  // ---------------- A body that fails with a database error ----------------

  @Test
  void anErrorIsItselfWhileTheGuardIsThere() {
    errors.put(BODY, FOREIGN_KEY);
    Throwable failure = failure(GuardedTransactionsFailureTest::body);
    assertCode(FOREIGN_KEY, failure);
    assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD, BODY, CHECK);
  }

  @Test
  void anErrorAfterAHiddenRollbackIsReportedAsOne() {
    errors.put(BODY, FOREIGN_KEY);
    errors.put(CHECK, GuardedTransactions.ER_SP_DOES_NOT_EXIST);
    Throwable failure = failure(GuardedTransactionsFailureTest::body);
    assertInstanceOf(HiddenRollbackException.class, failure);
    assertCode(GuardedTransactions.ER_SP_DOES_NOT_EXIST, failure.getCause());
    assertEquals(1, failure.getSuppressed().length);
    assertCode(FOREIGN_KEY, failure.getSuppressed()[0]);
    assertRolledBack(failure, TransactionEvent.Outcome.HIDDEN_ROLLBACK, GUARD, BODY, CHECK);
  }

  /** As a hook's dependent stage reports it. */
  @Test
  void aWrappedErrorIsCheckedToo() {
    errors.put(BODY, FOREIGN_KEY);
    errors.put(CHECK, GuardedTransactions.ER_SP_DOES_NOT_EXIST);
    Throwable failure =
        failure(conn -> body(conn).recover(error -> Future.failedFuture(new CompletionException(error))));
    assertInstanceOf(HiddenRollbackException.class, failure);
    assertCode(FOREIGN_KEY, failure.getSuppressed()[0]);
  }

  /** Unwrapped only to classify it: the caller gets what the body failed with. */
  @Test
  void aWrappedErrorStaysWrappedWhileTheGuardIsThere() throws Exception {
    errors.put(BODY, FOREIGN_KEY);
    AtomicReference<Throwable> wrapped = new AtomicReference<>();
    // The future's own cause: CompletableFuture.get() would unwrap it
    Throwable failure =
        await(
            GuardedTransactions.run(
                    pool,
                    "op",
                    observer,
                    conn ->
                        body(conn)
                            .recover(
                                error -> {
                                  wrapped.set(new CompletionException(error));
                                  return Future.failedFuture(wrapped.get());
                                }))
                .transform(done -> Future.succeededFuture(done.cause())));
    assertSame(wrapped.get(), failure);
    assertCode(FOREIGN_KEY, failure.getCause());
    assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD, BODY, CHECK);
  }

  /** The conflict was still to be reported, and is to the check. */
  @Test
  void aConflictReportedToTheCheckIsTheFailure() {
    for (int conflict : new int[] {1213, 1020}) {
      reset();
      errors.put(BODY, FOREIGN_KEY);
      errors.put(CHECK, conflict);
      Throwable failure = failure(GuardedTransactionsFailureTest::body);
      assertCode(conflict, failure);
      assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD, BODY, CHECK);
    }
  }

  @Test
  void aCheckThatFailsOtherwiseLeavesTheError() {
    errors.put(BODY, FOREIGN_KEY);
    errors.put(CHECK, 1064);
    Throwable failure = failure(GuardedTransactionsFailureTest::body);
    assertCode(FOREIGN_KEY, failure);
    assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD, BODY, CHECK);
  }

  @Test
  void aConnectionLostInTheCheckLeavesTheErrorAndIsDiscarded() {
    errors.put(BODY, FOREIGN_KEY);
    errors.put(CHECK, CUT);
    assertCode(FOREIGN_KEY, failure(GuardedTransactionsFailureTest::body));
    assertEquals(List.of(GUARD, BODY, CHECK), queries.subList(2, queries.size()));
    assertEquals(TransactionEvent.Outcome.ROLLED_BACK, observer.single().outcome());
    assertEquals(TransactionEvent.ConnectionDisposition.DISCARDED, observer.single().connection());
  }

  /** They say that the transaction rolled back, or may have: the guard gone with it isn't a hidden rollback. */
  @Test
  void anErrorThatSaysItRolledBackIsntChecked() {
    for (int code : new int[] {1213, 1020, 1205, 1206}) {
      reset();
      errors.put(BODY, code);
      errors.put(CHECK, GuardedTransactions.ER_SP_DOES_NOT_EXIST);
      Throwable failure = failure(GuardedTransactionsFailureTest::body);
      assertCode(code, failure);
      assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD, BODY);
    }
  }

  // ---------------- Other failures: no check, no extra round trip ----------------

  @Test
  void aRefusalIsntChecked() {
    IllegalStateException refusal = new IllegalStateException("refused");
    Throwable failure = failure(conn -> body(conn).compose(ignored -> Future.failedFuture(refusal)));
    assertSame(refusal, failure);
    assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD, BODY);
  }

  @Test
  void aBodyThatThrowsIsntChecked() {
    IllegalStateException thrown = new IllegalStateException("thrown");
    Throwable failure =
        failure(
            conn -> {
              throw thrown;
            });
    assertSame(thrown, failure);
    assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD);
  }

  @Test
  void aBodyThatThrowsAnErrorOrReturnsNothingIsRolledBack() {
    AssertionError thrown = new AssertionError("thrown");
    Throwable failure =
        failure(
            conn -> {
              throw thrown;
            });
    assertSame(thrown, failure);
    assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD);
    queries.clear();
    assertInstanceOf(NullPointerException.class, failureOf(conn -> null));
    assertEquals(List.of("SET autocommit = 0", "BEGIN", GUARD, "ROLLBACK", "SET autocommit = 1"), queries);
  }

  @Test
  void aHiddenRollbackFoundByTheBodyIsntCheckedAgain() {
    HiddenRollbackException found = new HiddenRollbackException(new IllegalStateException("savepoint gone"));
    Throwable failure = failure(conn -> body(conn).compose(ignored -> Future.failedFuture(found)));
    assertSame(found, failure);
    assertRolledBack(failure, TransactionEvent.Outcome.HIDDEN_ROLLBACK, GUARD, BODY);
  }

  /** Without its savepoint, a check would find none, and call it a hidden rollback. */
  @Test
  void aGuardThatCantBeSetIsntChecked() {
    errors.put(GUARD, 1064);
    errors.put(CHECK, GuardedTransactions.ER_SP_DOES_NOT_EXIST);
    Throwable failure = failure(GuardedTransactionsFailureTest::body);
    assertCode(1064, failure);
    assertRolledBack(failure, TransactionEvent.Outcome.NOT_STARTED, GUARD);
  }

  @Test
  void aCommitThatFailsIsntChecked() {
    errors.put("COMMIT", 1213);
    Throwable failure = failure(GuardedTransactionsFailureTest::body);
    assertCode(1213, failure);
    assertFalse(queries.contains(CHECK), queries.toString());
  }

  @Test
  void aCommitWithoutAnswerIsUnknownAsBefore() {
    errors.put("COMMIT", CUT);
    assertInstanceOf(CommitOutcomeUnknownException.class, failure(GuardedTransactionsFailureTest::body));
    assertFalse(queries.contains(CHECK), queries.toString());
  }

  /** The successful path sends what it did before there was a check. */
  @Test
  void aSuccessCostsNothingMore() throws Exception {
    await(GuardedTransactions.run(pool, "op", observer, GuardedTransactionsFailureTest::body));
    assertEquals(
        List.of(
            "SET autocommit = 0",
            "BEGIN",
            GUARD,
            BODY,
            "RELEASE SAVEPOINT flower_tx_guard",
            "COMMIT",
            "SET autocommit = 1"),
        queries);
  }

  // ---------------- failAfterCheck ----------------

  private static final IllegalStateException REASON = new IllegalStateException("the reason read");

  /** Runs the body, then fails for {@link #REASON}, once {@link #READ} has run. */
  private static Future<Void> bodyThenDiagnosed(SqlConnection conn) {
    return body(conn).compose(ignored -> GuardedTransactions.failAfterCheck(diagnosing -> read(diagnosing, REASON)));
  }

  private static Future<Throwable> read(SqlConnection conn, Throwable reason) {
    return conn.query(READ).execute().map(ignored -> reason);
  }

  @Test
  void theReasonIsReadOnceTheGuardIsFoundThere() {
    Throwable failure = failure(GuardedTransactionsFailureTest::bodyThenDiagnosed);
    assertSame(REASON, failure);
    assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD, BODY, CHECK, READ);
  }

  @Test
  void noReasonIsReadAfterAHiddenRollback() {
    errors.put(CHECK, GuardedTransactions.ER_SP_DOES_NOT_EXIST);
    Throwable failure = failure(GuardedTransactionsFailureTest::bodyThenDiagnosed);
    assertInstanceOf(HiddenRollbackException.class, failure);
    assertRolledBack(failure, TransactionEvent.Outcome.HIDDEN_ROLLBACK, GUARD, BODY, CHECK);
  }

  @Test
  void noReasonIsReadIfTheCheckFails() {
    for (int code : new int[] {1213, 1020, 1064}) {
      reset();
      errors.put(CHECK, code);
      Throwable failure = failure(GuardedTransactionsFailureTest::bodyThenDiagnosed);
      assertCode(code, failure);
      assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD, BODY, CHECK);
    }
  }

  /** E.g. a conflict since the check: retried as one, and not checked again. */
  @Test
  void aReasonThatCantBeReadFailsWithThat() {
    errors.put(READ, 1213);
    Throwable failure = failure(GuardedTransactionsFailureTest::bodyThenDiagnosed);
    assertCode(1213, failure);
    assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD, BODY, CHECK, READ);
  }

  @Test
  void aConnectionLostReadingTheReasonIsDiscarded() {
    errors.put(READ, CUT);
    Throwable failure = failure(GuardedTransactionsFailureTest::bodyThenDiagnosed);
    assertFalse(failure instanceof CommitOutcomeUnknownException, "no COMMIT was sent: " + failure);
    assertFalse(queries.contains("COMMIT"), queries.toString());
    assertEquals(TransactionEvent.ConnectionDisposition.DISCARDED, observer.single().connection());
  }

  /**
   * A conflict still to be reported, as on Galera, fails the cleanup's ROLLBACK, so autocommit isn't restored: the
   * cleanup is sent again, and the connection kept.
   */
  @Test
  void aCleanupRefusedOnceIsSentAgainAndTheConnectionKept() {
    errorsOnce.put("ROLLBACK", 1213);
    IllegalStateException refusal = new IllegalStateException("refused");
    Throwable failure = failure(conn -> body(conn).compose(ignored -> Future.failedFuture(refusal)));
    assertSame(refusal, failure);
    assertEquals(
        List.of(GuardedTransactions.PROLOGUE, BODY, GuardedTransactions.CLEANUP, GuardedTransactions.CLEANUP),
        packets);
    assertEquals(TransactionEvent.ConnectionDisposition.RETURNED, observer.single().connection());
  }

  /** A cleanup lost with its connection isn't sent again: the connection is discarded. */
  @Test
  void aCleanupLostWithItsConnectionIsntSentAgain() {
    errors.put("ROLLBACK", CUT);
    failure(conn -> body(conn).compose(ignored -> Future.failedFuture(new IllegalStateException("refused"))));
    assertEquals(1, queries.stream().filter("ROLLBACK"::equals).count(), queries.toString());
    assertEquals(TransactionEvent.ConnectionDisposition.DISCARDED, observer.single().connection());
  }

  /** Whatever the diagnosis left open goes with the connection: autocommit isn't restored, which would commit it. */
  @Test
  void aRollbackThatFailsAfterADiagnosisDiscardsTheConnection() {
    errors.put("ROLLBACK", 1064);
    assertSame(REASON, failure(GuardedTransactionsFailureTest::bodyThenDiagnosed));
    assertFalse(queries.contains("SET autocommit = 1"), queries.toString());
    assertFalse(queries.contains("COMMIT"), queries.toString());
    assertEquals(TransactionEvent.ConnectionDisposition.DISCARDED, observer.single().connection());
  }

  /**
   * A query the body kept, run by the diagnosis: refused. The diagnosis has a connection of its own; the body's
   * stays ended.
   */
  @Test
  void aQueryTheBodyKeptCantRunInTheDiagnosis() {
    Throwable failure =
        failure(
            conn -> {
              Query<RowSet<Row>> kept = conn.query("KEPT");
              return body(conn)
                  .compose(
                      ignored ->
                          GuardedTransactions.failAfterCheck(
                              diagnosing -> {
                                assertTrue(GuardedTransactions.inTransaction(diagnosing));
                                assertFalse(GuardedTransactions.inTransaction(conn), "the body's stays ended");
                                return kept.execute().map(rows -> REASON);
                              }));
            });
    assertInstanceOf(IllegalStateException.class, failure);
    assertNotSame(REASON, failure, "the kept query was refused, so no reason was read");
    assertFalse(queries.contains("KEPT"), queries.toString());
    assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD, BODY, CHECK);
  }

  /** Nothing it returns lets the transaction commit: the body's writes are undone by then. */
  @Test
  void aDiagnosisWithoutAReasonStillFails() {
    Throwable failure =
        failure(conn -> body(conn).compose(ignored -> GuardedTransactions.failAfterCheck(c -> read(c, null))));
    assertInstanceOf(IllegalStateException.class, failure);
    assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD, BODY, CHECK, READ);
  }

  @Test
  void aDiagnosisThatThrowsFailsWithThat() {
    Throwable failure =
        failure(
            conn ->
                body(conn)
                    .compose(
                        ignored ->
                            GuardedTransactions.failAfterCheck(
                                c -> {
                                  throw REASON;
                                })));
    assertSame(REASON, failure);
    assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD, BODY, CHECK);
  }

  /** A body that recovers it commits what it did: nothing was undone, as the check runs only once the body failed. */
  @Test
  void aBodyThatRecoversItHasNothingUndone() throws Exception {
    await(
        GuardedTransactions.run(
            pool, "op", observer, conn -> bodyThenDiagnosed(conn).recover(ignored -> Future.succeededFuture())));
    assertFalse(queries.contains(CHECK), queries.toString());
    assertTrue(queries.contains("COMMIT"), queries.toString());
  }

  // ---------------- FIX-11: the guard's statements packed ----------------

  @Test
  void aCommitIsThreeQueriesAndARollbackTwo() throws Exception {
    await(GuardedTransactions.run(pool, "op", observer, GuardedTransactionsFailureTest::body));
    assertEquals(
        List.of(GuardedTransactions.PROLOGUE, BODY, GuardedTransactions.EPILOGUE, GuardedTransactions.RESTORE),
        packets);
    reset();
    failure(conn -> body(conn).compose(ignored -> Future.failedFuture(new IllegalStateException("refused"))));
    assertEquals(List.of(GuardedTransactions.PROLOGUE, BODY, GuardedTransactions.CLEANUP), packets);
  }

  @Test
  void theReleaseFoundGoneIsAHiddenRollbackAndTheCommitNeverRuns() {
    errors.put("RELEASE SAVEPOINT flower_tx_guard", GuardedTransactions.ER_SP_DOES_NOT_EXIST);
    Throwable failure = failure(GuardedTransactionsFailureTest::body);
    assertInstanceOf(HiddenRollbackException.class, failure);
    assertCode(GuardedTransactions.ER_SP_DOES_NOT_EXIST, failure.getCause());
    assertFalse(queries.contains("COMMIT"), queries.toString());
    assertEquals(List.of("ROLLBACK", "SET autocommit = 1"), queries.subList(queries.size() - 2, queries.size()));
    assertEquals(TransactionEvent.Outcome.HIDDEN_ROLLBACK, observer.single().outcome());
    assertEquals(TransactionEvent.ConnectionDisposition.RETURNED, observer.single().connection());
  }

  /** E.g. a conflict reported to the release: known, as the COMMIT never ran. */
  @Test
  void theReleaseRefusedOtherwiseIsAKnownFailure() {
    errors.put("RELEASE SAVEPOINT flower_tx_guard", 1213);
    Throwable failure = failure(GuardedTransactionsFailureTest::body);
    assertCode(1213, failure);
    assertFalse(queries.contains("COMMIT"), queries.toString());
    assertEquals(TransactionEvent.Outcome.ROLLED_BACK, observer.single().outcome());
  }

  /**
   * The connection lost in the epilogue: unknown, whether before the release's reply, or after it, before the
   * COMMIT's. Either way the COMMIT went with the release.
   */
  @Test
  void aConnectionLostInTheEpilogueIsAnUnknownOutcome() {
    for (String lost : List.of("RELEASE SAVEPOINT flower_tx_guard", "COMMIT")) {
      reset();
      errors.put(lost, CUT);
      Throwable failure = failure(GuardedTransactionsFailureTest::body);
      assertInstanceOf(CommitOutcomeUnknownException.class, failure, lost);
      assertEquals(TransactionEvent.Outcome.OUTCOME_UNKNOWN, observer.single().outcome(), lost);
      assertEquals(TransactionEvent.ConnectionDisposition.DISCARDED, observer.single().connection(), lost);
    }
  }

  @Test
  void aRestoreThatFailsAfterTheCommitKeepsItAndDiscardsTheConnection() throws Exception {
    errors.put("SET autocommit = 1", 1064);
    await(GuardedTransactions.run(pool, "op", observer, GuardedTransactionsFailureTest::body));
    assertEquals(TransactionEvent.Outcome.COMMITTED, observer.single().outcome());
    assertEquals(TransactionEvent.ConnectionDisposition.DISCARDED, observer.single().connection());
  }

  /**
   * A prologue refused at any of its statements, e.g. as a connection without several statements a query refuses the
   * whole: the body never runs, and nothing is checked.
   */
  @Test
  void aPrologueThatFailsNeverRunsTheBody() {
    for (String refused : List.of("SET autocommit = 0", "BEGIN", GUARD)) {
      reset();
      errors.put(refused, 1064);
      AtomicBoolean ran = new AtomicBoolean();
      Throwable failure =
          failure(
              conn -> {
                ran.set(true);
                return body(conn);
              });
      assertCode(1064, failure);
      assertFalse(ran.get(), refused);
      assertFalse(queries.contains(BODY), queries.toString());
      assertFalse(queries.contains(CHECK), queries.toString());
      assertEquals(List.of("ROLLBACK", "SET autocommit = 1"), queries.subList(queries.size() - 2, queries.size()));
      assertEquals(TransactionEvent.Outcome.NOT_STARTED, observer.single().outcome(), refused);
      assertEquals(TransactionEvent.ConnectionDisposition.RETURNED, observer.single().connection(), refused);
    }
  }

  /** Closing is refused, and fails the transaction: its writes rolled back, its connection given back clean. */
  @Test
  void aBodyThatClosesItsConnectionIsRolledBack() {
    AtomicReference<Throwable> closing = new AtomicReference<>();
    Throwable failure =
        failure(
            conn ->
                body(conn)
                    .compose(ignored -> conn.close().recover(error -> {
                      closing.set(error);
                      return Future.succeededFuture();
                    })));
    assertInstanceOf(IllegalStateException.class, closing.get());
    assertInstanceOf(IllegalStateException.class, failure);
    assertRolledBack(failure, TransactionEvent.Outcome.ROLLED_BACK, GUARD, BODY);
  }

  /** Once the body has ended, nothing it executes runs: neither before the COMMIT, nor after it. */
  @Test
  void nothingTheBodyExecutesAfterItEndsRuns() throws Exception {
    AtomicReference<SqlConnection> kept = new AtomicReference<>();
    AtomicBoolean inside = new AtomicBoolean();
    await(
        GuardedTransactions.run(
            pool,
            "op",
            observer,
            conn -> {
              kept.set(conn);
              inside.set(GuardedTransactions.inTransaction(conn));
              return body(conn);
            }));
    assertTrue(inside.get());
    SqlConnection late = kept.get();
    assertFalse(GuardedTransactions.inTransaction(late));
    ExecutionException e = assertThrows(ExecutionException.class, () -> await(late.query("LATE").execute()));
    assertInstanceOf(IllegalStateException.class, e.getCause());
    assertThrows(ExecutionException.class, () -> await(late.preparedQuery("LATE").execute()));
    assertFalse(queries.contains("LATE"), queries.toString());
  }

  /** A statement the body didn't wait for is in the transaction: the COMMIT waits for it, as Vert.x's did. */
  @Test
  void aStatementStillExecutingWhenTheBodyEndsIsWaitedFor() throws Exception {
    AtomicReference<Future<RowSet<Row>>> slow = new AtomicReference<>();
    await(
        GuardedTransactions.run(
            pool,
            "op",
            observer,
            conn -> {
              slow.set(conn.query(SLOW).execute());
              return Future.succeededFuture();
            }));
    assertTrue(slow.get().succeeded(), "completed before the transaction did");
    assertTrue(queries.indexOf(SLOW) < queries.indexOf("COMMIT"), queries.toString());
  }

  /** Failures of every kind, over and over, on one connection: each given back clean, none left in a transaction. */
  @Test
  void repeatedFailuresLeaveNothingBehind() throws Exception {
    List<SqlConnection> bodies = new CopyOnWriteArrayList<>();
    List<Function<SqlConnection, Future<Void>>> failing =
        List.of(
            conn -> body(conn).compose(ignored -> Future.failedFuture(new IllegalStateException("refused"))),
            conn -> {
              throw new IllegalStateException("thrown");
            },
            conn -> body(conn).compose(ignored -> conn.close().recover(error -> Future.succeededFuture())),
            conn -> conn.query("FAILS").execute().mapEmpty());
    errors.put("FAILS", 1064);
    for (int round = 0; round < 40; round++) {
      Function<SqlConnection, Future<Void>> each = failing.get(round % failing.size());
      assertThrows(
          ExecutionException.class,
          () ->
              await(
                  GuardedTransactions.run(
                      pool,
                      "op",
                      observer,
                      conn -> {
                        bodies.add(conn);
                        return each.apply(conn);
                      })));
    }
    await(GuardedTransactions.run(pool, "op", observer, GuardedTransactionsFailureTest::body));
    assertEquals(41, observer.events().size());
    for (TransactionEvent event : observer.events()) {
      assertEquals(TransactionEvent.ConnectionDisposition.RETURNED, event.connection(), event.toString());
    }
    for (SqlConnection body : bodies) {
      assertFalse(GuardedTransactions.inTransaction(body));
    }
  }

  /** A connection with autocommit off, outside the guard, isn't in a transaction anyone will end. */
  @Test
  void anUnguardedConnectionIsntInATransaction() throws Exception {
    SqlConnection conn = await(pool.getConnection());
    try {
      await(conn.query("SET autocommit = 0").execute());
      assertFalse(GuardedTransactions.inTransaction(conn));
    } finally {
      await(conn.close());
    }
  }

  // ---------------- Helpers ----------------

  /** For a test's next round. */
  private void reset() {
    errors.clear();
    queries.clear();
    packets.clear();
    observer = new RecordingObserver();
  }

  private static Future<Void> body(SqlConnection conn) {
    return conn.query(BODY).execute().mapEmpty();
  }

  /** What the transaction fails with, for its caller and its observer alike. */
  private Throwable failure(Function<SqlConnection, Future<Void>> body) {
    Throwable failure = failureOf(body);
    assertSame(failure, observer.single().failure());
    return failure;
  }

  private Throwable failureOf(Function<SqlConnection, Future<Void>> body) {
    return assertThrows(
            ExecutionException.class, () -> await(GuardedTransactions.run(pool, "op", observer, body)))
        .getCause();
  }

  /** Sent {@code statements} between its BEGIN and its ROLLBACK, never a COMMIT; the connection reusable. */
  private void assertRolledBack(Throwable failure, TransactionEvent.Outcome outcome, String... statements) {
    assertEquals(List.of("SET autocommit = 0", "BEGIN"), queries.subList(0, 2));
    int end = 2 + statements.length;
    assertEquals(List.of(statements), queries.subList(2, end), queries.toString());
    // The guard's, autocommit restored in the same query
    assertEquals(List.of("ROLLBACK", "SET autocommit = 1"), queries.subList(end, queries.size()));
    TransactionEvent event = observer.single();
    assertEquals(outcome, event.outcome());
    assertSame(failure, event.failure());
    assertEquals(TransactionEvent.ConnectionDisposition.RETURNED, event.connection());
    assertEquals(Duration.ZERO, event.commit());
  }

  private static void assertCode(int code, Throwable error) {
    assertEquals(code, assertInstanceOf(MySQLException.class, error, String.valueOf(error)).getErrorCode());
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }
}
