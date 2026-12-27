package com.flower.mysql.transactions;

import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.TransactionRollbackException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import javax.annotation.Nullable;

/**
 * Transactions guarded against a rollback the database doesn't report, for every MySQL transaction of flower's: the
 * Flow store's writes, Ephemra's, F-Locker's, and flower-cluster's own.
 */
public final class GuardedTransactions {
  private static final Logger LOGGER = Logger.getLogger(GuardedTransactions.class.getName());

  /** The guard's savepoint: set first in each transaction, released right before its COMMIT. */
  public static final String GUARD = "flower_tx_guard";

  /**
   * The guard's opening, one query of three statements (FIX-11): autocommit off, the transaction begun, the guard
   * set. Whichever fails, the rest never runs, and nothing of the body has.
   */
  static final String PROLOGUE = "SET autocommit = 0; BEGIN; SAVEPOINT " + GUARD;

  /**
   * The guard's release and the COMMIT, one query: nothing in between. If the release fails, the COMMIT never runs;
   * an error from either means nothing committed.
   */
  static final String EPILOGUE = "RELEASE SAVEPOINT " + GUARD + "; COMMIT";

  /** Restores autocommit, after a COMMIT. */
  static final String RESTORE = "SET autocommit = 1";

  /** Rolls back, then restores autocommit: only if the ROLLBACK succeeded, as a failed statement ends the query. */
  static final String CLEANUP = "ROLLBACK; " + RESTORE;

  /** {@code ER_SP_DOES_NOT_EXIST}: the savepoint doesn't exist, as after the transaction rolled back. */
  public static final int ER_SP_DOES_NOT_EXIST = 1305;

  /** Undoes everything since the guard, if it's still there: whether it is tells if the transaction is. */
  private static final String CHECK = "ROLLBACK TO SAVEPOINT " + GUARD;

  /** {@code ER_CHECKREAD}: MariaDB's snapshot conflict. */
  private static final int ER_CHECKREAD = 1020;
  /** {@code ER_LOCK_WAIT_TIMEOUT}: with {@code innodb_rollback_on_timeout}, it rolls the transaction back. */
  private static final int ER_LOCK_WAIT_TIMEOUT = 1205;
  /** {@code ER_LOCK_TABLE_FULL}: it rolls the transaction back. */
  private static final int ER_LOCK_TABLE_FULL = 1206;
  /** {@code ER_LOCK_DEADLOCK}: a deadlock, or on Galera a certification conflict. */
  private static final int ER_LOCK_DEADLOCK = 1213;

  /** How often an observer's failures are logged, at most. */
  private static final long OBSERVER_LOG_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);
  /** When an observer's failure was last logged; long ago at first. */
  private static final AtomicLong observerFailureLogged =
      new AtomicLong(System.nanoTime() - OBSERVER_LOG_INTERVAL_NANOS);

  private GuardedTransactions() {}

  /**
   * Runs {@code body} in a transaction of its own, and commits it. Fails with {@link CommitOutcomeUnknownException}
   * if the commit wasn't acknowledged; any other failure means nothing was committed.
   *
   * <p>Guarded against a rollback the database didn't report (see {@link HiddenRollbackException}): on Galera, a
   * conflicting commit on another member rolls the transaction back, and reports it to the next command, which may
   * be a prepared statement's close, whose reply there isn't. Then:
   *
   * <ul>
   *   <li>Autocommit is off for the transaction, so statements after such a rollback don't each commit on their own:
   *       they start a new transaction, which the guard rolls back.
   *   <li>A savepoint is set right after it begins, and released right before the COMMIT, both as plain queries: a
   *       rollback removes it, so its release fails, and the transaction fails with {@link HiddenRollbackException},
   *       nothing of it committed. Nothing is sent between the release and the COMMIT: a rollback after the release
   *       is reported to the COMMIT.
   *   <li>Autocommit is restored once the transaction has ended: after its COMMIT, or a ROLLBACK that succeeded,
   *       never with work outstanding, which restoring it would commit. A connection that can't be cleaned up so is
   *       discarded, never given back to the pool.
   * </ul>
   *
   * <p>The statements go as few queries, several statements each (FIX-11): {@link #PROLOGUE} before the body, {@link
   * #EPILOGUE} after it, then {@link #RESTORE}; {@link #CLEANUP} in their place if the transaction fails. A failed
   * statement ends its query, so what follows it never runs. The connection must allow several statements a query,
   * as Vert.x's does unless {@code CLIENT_MULTI_STATEMENTS} is turned off: otherwise every transaction fails, its
   * body never run, and its connection is discarded. A {@link #EPILOGUE} without a reply, e.g. its connection lost,
   * is {@link CommitOutcomeUnknownException}, even if the release's reply came: the COMMIT may have run.
   *
   * <p>{@code body} gets a connection of the guard's (see {@link #inTransaction}): once {@code body} has ended,
   * whatever it executes on it is refused, and what it was still executing is waited for. Closing it is refused, and
   * fails the transaction.
   *
   * <p>A hidden rollback can also make {@code body} itself fail, with an error that isn't the cause: e.g. a foreign
   * key's, as rows it deleted are back. So if it fails with a database error, whether the savepoint is still there is
   * checked first: if it's gone, the transaction fails with {@link HiddenRollbackException}, that error suppressed in
   * it; if the check reports a conflict (error 1213 or 1020), with that; otherwise with the body's own failure. Not
   * checked: errors that say themselves that the transaction may have rolled back (1213, 1020, 1205 and 1206), and
   * failures other than the database's, such as a refusal, which cost nothing extra. For a refusal that depends on
   * the transaction still being there, see {@link #failAfterCheck}.
   *
   * <p>A savepoint that's gone proves that the transaction is, not why: {@code body} must not commit, roll back, run
   * statements that commit implicitly, change autocommit, or touch the guard's savepoint.
   */
  public static <T> Future<T> run(Pool pool, Function<SqlConnection, Future<T>> body) {
    return run(pool, "", TransactionObserver.NONE, body);
  }

  /**
   * {@link #run(Pool, Function)}, telling {@code observer} about it, as {@code operation}: once, after its outcome
   * and its connection's disposition are known, before the caller is.
   *
   * @param operation a label from the caller's small fixed set, e.g. {@code store.save}
   */
  public static <T> Future<T> run(
      Pool pool, String operation, TransactionObserver observer, Function<SqlConnection, Future<T>> body) {
    return run(pool, operation, observer, body, PhysicalConnections::close);
  }

  /**
   * {@link #run(Pool, Function)}, with {@code discard} closing a connection's physical connection in place of {@link
   * PhysicalConnections#close}: e.g. for tests, one that fails.
   */
  public static <T> Future<T> run(
      Pool pool, Function<SqlConnection, Future<T>> body, Function<SqlConnection, Future<Void>> discard) {
    return run(pool, "", TransactionObserver.NONE, body, discard);
  }

  /** {@link #run(Pool, String, TransactionObserver, Function)}, with {@code discard}: e.g. for tests. */
  public static <T> Future<T> run(
      Pool pool,
      String operation,
      TransactionObserver observer,
      Function<SqlConnection, Future<T>> body,
      Function<SqlConnection, Future<Void>> discard) {
    return run(pool, operation, observer, body, discard, SqlConnection::close);
  }

  /**
   * For a body to return when it must fail, but why is still to be read from the database: e.g. an update that matched
   * no row. {@link #run} first checks that the transaction wasn't rolled back unreported, as then the update may have
   * matched none for that reason alone, and what's read next would be in another transaction. If it was, the
   * transaction fails with {@link HiddenRollbackException}, and {@code diagnosis} isn't run.
   *
   * <p>Otherwise {@code diagnosis} reads the reason, and the transaction fails with it. By then everything the body
   * did is undone, and nothing can commit any more, whatever {@code diagnosis} returns: it runs after the body has
   * ended, and only its exception counts. It may read a snapshot older than what refused the update, so it must allow
   * for finding no reason. Its own failure, or the check's, fails the transaction instead.
   *
   * <p>{@code diagnosis} is bound by the body's rules (see {@link #run(Pool, Function)}): it must not commit, roll back,
   * run statements that commit implicitly, or change autocommit. It should only read.
   *
   * @param diagnosis completes with why the transaction fails, on the transaction's connection
   * @return a failed future, for the body to return as it is
   */
  public static <T> Future<T> failAfterCheck(Function<SqlConnection, Future<Throwable>> diagnosis) {
    return Future.failedFuture(new UndiagnosedException(diagnosis));
  }

  /** A body's failure whose reason {@link #run} is still to read: see {@link #failAfterCheck}. Never its caller's. */
  private static final class UndiagnosedException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final transient Function<SqlConnection, Future<Throwable>> diagnosis;

    UndiagnosedException(Function<SqlConnection, Future<Throwable>> diagnosis) {
      super("The transaction must fail; why wasn't read, as it's not in GuardedTransactions.run", null, false, false);
      this.diagnosis = Objects.requireNonNull(diagnosis, "diagnosis");
    }
  }

  /**
   * Whether {@code connection} is in a transaction: a guarded transaction's, while its body runs, or one begun through
   * Vert.x, e.g. {@link SqlConnection#begin()} or {@link Pool#withTransaction}. Not just a session with autocommit
   * off: such a connection isn't in a transaction anyone will end.
   */
  public static boolean inTransaction(SqlConnection connection) {
    if (connection instanceof GuardedConnection) {
      return ((GuardedConnection) connection).isOpen();
    }
    return connection.transaction() != null;
  }

  /**
   * The full form, for tests: {@code giveBack} gives a cleaned-up connection back to the pool in place of {@link
   * SqlConnection#close}, e.g. one that fails.
   */
  static <T> Future<T> run(
      Pool pool,
      String operation,
      TransactionObserver observer,
      Function<SqlConnection, Future<T>> body,
      Function<SqlConnection, Future<Void>> discard,
      Function<SqlConnection, Future<Void>> giveBack) {
    // No observer, no attempt state: nothing allocated, no clock read
    Attempt attempt = observer == TransactionObserver.NONE ? Attempt.NONE : new Attempt(operation, observer);
    Future<SqlConnection> checkout;
    try {
      checkout = pool.getConnection();
    } catch (RuntimeException e) {
      checkout = Future.failedFuture(e);
    }
    return checkout.transform(
        got -> {
          attempt.checkedOut();
          if (got.failed()) {
            attempt.notAcquired(got.cause());
            return Future.<T>failedFuture(got.cause());
          }
          return guarded(got.result(), body, discard, giveBack, attempt);
        });
  }

  /**
   * Runs the guarded transaction: {@link #PROLOGUE}, the body on a {@link GuardedConnection}, then {@link #EPILOGUE}
   * and {@link #RESTORE}, or {@link #CLEANUP}. Then gives the connection back to the pool only if it's clean: the
   * transaction ended, by its COMMIT or a ROLLBACK that succeeded, and autocommit restored. Otherwise the connection
   * is discarded: the server rolls back what's open. Autocommit is never restored after a ROLLBACK that didn't
   * succeed, which would commit what's outstanding. The transaction's outcome is kept either way: an acknowledged
   * COMMIT stays a success.
   */
  private static <T> Future<T> guarded(
      SqlConnection conn,
      Function<SqlConnection, Future<T>> body,
      Function<SqlConnection, Future<Void>> discard,
      Function<SqlConnection, Future<Void>> giveBack,
      Attempt attempt) {
    return send(conn, PROLOGUE)
        .transform(
            begun -> {
              if (begun.failed()) {
                // The body never ran: nothing to check
                return Future.<T>failedFuture(begun.cause());
              }
              attempt.bodyStarted();
              GuardedConnection guarded = new GuardedConnection(conn);
              return call(() -> body.apply(guarded))
                  .transform(
                      ran ->
                          guarded
                              .end()
                              .transform(
                                  drained -> {
                                    attempt.bodyEnded();
                                    if (ran.succeeded() && guarded.closeAttempted()) {
                                      return Future.<T>failedFuture(
                                          new IllegalStateException(
                                              "The body closed its connection: the transaction is rolled back"));
                                    }
                                    return ran.succeeded()
                                        ? releaseGuardAndCommit(conn, ran.result(), attempt)
                                        : failureOf(conn, ran.cause())
                                            .compose(failure -> Future.<T>failedFuture(failure));
                                  }));
            })
        .transform(
            done -> {
              attempt.ended(done.cause());
              return dispose(conn, done, done.succeeded() ? send(conn, RESTORE) : cleanUp(conn), discard, giveBack, attempt);
            });
  }

  /**
   * Once the session is {@code cleaned} up, gives the connection back, or discards it if that failed, and tells the
   * observer; then completes with the transaction's outcome, {@code done}, whatever became of the connection.
   */
  private static <T> Future<T> dispose(
      SqlConnection conn,
      AsyncResult<T> done,
      Future<Void> cleaned,
      Function<SqlConnection, Future<Void>> discard,
      Function<SqlConnection, Future<Void>> giveBack,
      Attempt attempt) {
    return cleaned.transform(
        result ->
            (result.succeeded() ? giveBack(conn, giveBack) : discard(conn, discard, result.cause()))
                .transform(
                    disposal -> {
                      attempt.disposed(result.cause(), disposal.result());
                      return done.succeeded()
                          ? Future.succeededFuture(done.result())
                          : Future.<T>failedFuture(done.cause());
                    }));
  }

  /**
   * Sends {@link #CLEANUP}, and once more if the server refused it. A conflict still to be reported, e.g. on Galera
   * one that rolled the transaction back while the body was failing, fails the next statement: the ROLLBACK, so
   * autocommit isn't restored, though the session is rolled back and fine. Sent again, it succeeds. The guard before
   * FIX-11 did the same with its two ROLLBACKs, the driver's, whose failure it ignored, and its own. Any other failure,
   * or a second refusal, and the connection is discarded.
   */
  private static Future<Void> cleanUp(SqlConnection conn) {
    return send(conn, CLEANUP)
        .recover(refused -> refused instanceof MySQLException ? send(conn, CLEANUP) : Future.failedFuture(refused));
  }

  /** Sends {@code sql} as a query, one or several statements; fails if any does, or if it can't be sent. */
  private static Future<Void> send(SqlConnection conn, String sql) {
    return call(() -> conn.query(sql).execute().mapEmpty());
  }

  /**
   * Sends {@link #EPILOGUE}. A database error is the release's or the COMMIT's: either way nothing committed, and
   * the release's 1305 is a hidden rollback. Anything else, e.g. a lost connection, leaves the outcome unknown: the
   * COMMIT went with the release, and may have run.
   */
  private static <T> Future<T> releaseGuardAndCommit(SqlConnection conn, T value, Attempt attempt) {
    return send(conn, EPILOGUE)
        .transform(
            sent -> {
              attempt.commitEnded();
              if (sent.succeeded()) {
                return Future.succeededFuture(value);
              }
              Throwable error = unwrap(sent.cause());
              if (isSavepointGone(error)) {
                return Future.failedFuture(new HiddenRollbackException(error));
              }
              return Future.failedFuture(
                  error instanceof MySQLException ? error : new CommitOutcomeUnknownException(error));
            });
  }

  /** What became of a connection, and why that failed, if it did. */
  record Disposal(TransactionEvent.ConnectionDisposition disposition, @Nullable Throwable failure) {
    /** The dispositions without a failure: shared, so the common path allocates none. */
    static final Disposal RETURNED = new Disposal(TransactionEvent.ConnectionDisposition.RETURNED, null);

    static final Disposal DISCARDED = new Disposal(TransactionEvent.ConnectionDisposition.DISCARDED, null);
    static final Disposal NOT_ACQUIRED = new Disposal(TransactionEvent.ConnectionDisposition.NOT_ACQUIRED, null);
  }

  /**
   * Gives a cleaned-up connection back to the pool. A failure to is reported, and changes nothing else: the
   * transaction's outcome stands.
   */
  private static Future<Disposal> giveBack(SqlConnection conn, Function<SqlConnection, Future<Void>> giveBack) {
    Future<Void> given;
    try {
      given = giveBack.apply(conn);
    } catch (RuntimeException e) {
      given = Future.failedFuture(e);
    }
    return given.transform(
        done ->
            Future.succeededFuture(
                done.succeeded()
                    ? Disposal.RETURNED
                    : new Disposal(TransactionEvent.ConnectionDisposition.RETURN_FAILED, done.cause())));
  }

  /**
   * Closes {@code conn}'s physical connection, so the pool can't reuse it, and the server rolls back what's open.
   * If that can't be confirmed, nothing else is tried: the connection stays out of the pool, never given back,
   * until it closes otherwise, e.g. by the idle timeout.
   *
   * @return {@code DISCARDED}, or {@code DISCARD_FAILED} with why
   */
  private static Future<Disposal> discard(
      SqlConnection conn, Function<SqlConnection, Future<Void>> discard, Throwable why) {
    log(Level.WARNING, "Couldn't clean this transaction's session up; discarding its connection", why);
    Future<Void> closed;
    try {
      closed = discard.apply(conn);
    } catch (RuntimeException e) {
      closed = Future.failedFuture(e);
    }
    return closed.transform(
        done -> {
          if (done.succeeded()) {
            // Its physical connection is closed, and the pool removes it. Not given back with close(): the pool
            // could hand it out before it's removed, closed
            return Future.succeededFuture(Disposal.DISCARDED);
          }
          log(
              Level.SEVERE,
              "Couldn't close the physical connection of a transaction not cleaned up: it stays out of the pool,"
                  + " its transaction open, until it closes otherwise, e.g. by the idle timeout",
              done.cause());
          return Future.succeededFuture(
              new Disposal(TransactionEvent.ConnectionDisposition.DISCARD_FAILED, done.cause()));
        });
  }

  /** The caller's future: failed if it throws, or returns none. */
  private static <T> Future<T> call(Supplier<Future<T>> work) {
    try {
      return Objects.requireNonNull(work.get(), "returned no Future");
    } catch (Throwable e) {
      // Errors too, as Vert.x does: the transaction must still be rolled back
      return Future.failedFuture(e);
    }
  }

  /**
   * What the transaction whose body failed with {@code failure} fails with: see {@link #run(Pool, Function)} and
   * {@link #failAfterCheck}. Never fails itself. The transaction is rolled back next, whatever this finds.
   */
  private static Future<Throwable> failureOf(SqlConnection conn, Throwable failure) {
    Throwable error = unwrap(failure);
    if (error instanceof UndiagnosedException) {
      Function<SqlConnection, Future<Throwable>> diagnosis = ((UndiagnosedException) error).diagnosis;
      return check(conn)
          .transform(
              checked -> {
                if (checked.failed()) {
                  Throwable found = unwrap(checked.cause());
                  return Future.succeededFuture(isSavepointGone(found) ? new HiddenRollbackException(found) : found);
                }
                // On a guarded connection of its own, over the body's, ended after it as the body's was. The body's
                // stays ended: a query it kept can't run now
                GuardedConnection diagnosing = new GuardedConnection(conn);
                return call(() -> diagnosis.apply(diagnosing))
                    .transform(
                        read ->
                            diagnosing
                                .end()
                                .transform(
                                    ended ->
                                        Future.succeededFuture(
                                            read.failed()
                                                ? read.cause()
                                                : read.result() != null
                                                    ? read.result()
                                                    : new IllegalStateException(
                                                        "The transaction must fail; no reason was given"))));
              });
    }
    if (!(error instanceof MySQLException) || saysItRolledBack(error)) {
      return Future.succeededFuture(failure);
    }
    return check(conn)
        .transform(
            checked -> {
              if (checked.succeeded()) {
                return Future.succeededFuture(failure);
              }
              Throwable found = unwrap(checked.cause());
              if (isSavepointGone(found)) {
                HiddenRollbackException hidden = new HiddenRollbackException(found);
                hidden.addSuppressed(error);
                return Future.succeededFuture(hidden);
              }
              if (isConflict(found)) {
                // A MySQLException keeps no suppressed ones: logged, or it would be lost
                log(Level.INFO, "A transaction failed with this error, then with a conflict, reported instead", error);
                return Future.succeededFuture(found);
              }
              return Future.succeededFuture(failure);
            });
  }

  /** Whether the transaction is still there: fails with error 1305 if its guard isn't. Undoes the body's writes. */
  private static Future<Void> check(SqlConnection conn) {
    return call(() -> conn.query(CHECK).execute().mapEmpty());
  }

  private static boolean isConflict(Throwable error) {
    return error instanceof MySQLException
        && (((MySQLException) error).getErrorCode() == ER_LOCK_DEADLOCK
            || ((MySQLException) error).getErrorCode() == ER_CHECKREAD);
  }

  /** Whether {@code error} itself says that the transaction rolled back, or may have: nothing hidden to look for. */
  private static boolean saysItRolledBack(Throwable error) {
    if (isConflict(error)) {
      return true;
    }
    int code = ((MySQLException) error).getErrorCode();
    return code == ER_LOCK_WAIT_TIMEOUT || code == ER_LOCK_TABLE_FULL;
  }

  private static boolean isSavepointGone(Throwable error) {
    return error instanceof MySQLException && ((MySQLException) error).getErrorCode() == ER_SP_DOES_NOT_EXIST;
  }

  /**
   * Whether a failed COMMIT is known not to have committed: the server answered it with an error (e.g. a Galera
   * certification conflict), or Vert.x had rolled the transaction back already, because a statement in it failed
   * (e.g. one the body recovered from), and didn't send the COMMIT. Anything else, e.g. a lost connection, leaves
   * the outcome unknown.
   */
  public static boolean isKnownRollback(Throwable commitError) {
    Throwable cause = unwrap(commitError);
    return cause instanceof MySQLException || cause instanceof TransactionRollbackException;
  }

  private static Throwable unwrap(Throwable error) {
    Throwable cause = error;
    while (cause instanceof CompletionException && cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause;
  }

  /**
   * One attempt's timings and outcome, as it goes: written by one attempt's callbacks, one after the other, each
   * completing the future the next depends on.
   */
  private static final class Attempt {
    /** For no observer: shared, never written, every method a no-op. */
    static final Attempt NONE = new Attempt();

    private final boolean enabled;
    private final String operation;
    private final TransactionObserver observer;
    private final long started;
    private long checkedOut;
    /** When the caller's statements ended, or 0 if they never started. */
    private long bodyEnded;
    private boolean bodyStarted;
    /** When the guard's release and the COMMIT ended, or 0 if the attempt didn't get there. */
    private long commitEnded;
    /** When the transaction's outcome was known, and cleanup began. */
    private long ended;
    private TransactionEvent.Outcome outcome = TransactionEvent.Outcome.NOT_STARTED;
    @Nullable private Throwable failure;

    private Attempt() {
      enabled = false;
      operation = "";
      observer = TransactionObserver.NONE;
      started = 0;
    }

    Attempt(String operation, TransactionObserver observer) {
      enabled = true;
      this.operation = Objects.requireNonNull(operation, "operation");
      this.observer = Objects.requireNonNull(observer, "observer");
      started = System.nanoTime();
    }

    void checkedOut() {
      if (enabled) {
        checkedOut = System.nanoTime();
      }
    }

    void bodyStarted() {
      if (enabled) {
        bodyStarted = true;
      }
    }

    void bodyEnded() {
      if (enabled) {
        bodyEnded = System.nanoTime();
      }
    }

    void commitEnded() {
      if (enabled) {
        commitEnded = System.nanoTime();
      }
    }

    /** The checkout failed: no transaction, no connection. */
    void notAcquired(Throwable cause) {
      if (!enabled) {
        return;
      }
      failure = cause;
      ended = checkedOut;
      emit(Disposal.NOT_ACQUIRED, null, checkedOut);
    }

    /** The transaction ended: committed if {@code cause} is null. Cleanup begins. */
    void ended(@Nullable Throwable cause) {
      if (!enabled) {
        return;
      }
      failure = cause;
      outcome = outcomeOf(cause);
      long now = System.nanoTime();
      // The ROLLBACK after a failed body or release is cleanup: it's measured from the phase's end
      ended = commitEnded != 0 ? commitEnded : bodyEnded != 0 ? bodyEnded : now;
    }

    private TransactionEvent.Outcome outcomeOf(@Nullable Throwable cause) {
      if (cause == null) {
        return TransactionEvent.Outcome.COMMITTED;
      }
      if (!bodyStarted) {
        return TransactionEvent.Outcome.NOT_STARTED;
      }
      Throwable error = unwrap(cause);
      if (error instanceof HiddenRollbackException) {
        return TransactionEvent.Outcome.HIDDEN_ROLLBACK;
      }
      if (error instanceof CommitOutcomeUnknownException) {
        return TransactionEvent.Outcome.OUTCOME_UNKNOWN;
      }
      return TransactionEvent.Outcome.ROLLED_BACK;
    }

    /** The connection's disposition is known; {@code cleanupFailure} is why the session couldn't be cleaned up. */
    void disposed(@Nullable Throwable cleanupFailure, Disposal disposal) {
      if (enabled) {
        emit(disposal, cleanupFailure, System.nanoTime());
      }
    }

    private void emit(Disposal disposal, @Nullable Throwable cleanupFailure, long disposed) {
      long bodyEnd = bodyEnded != 0 ? bodyEnded : Math.max(checkedOut, ended);
      TransactionEvent event =
          new TransactionEvent(
              operation,
              outcome,
              Duration.ofNanos(checkedOut - started),
              Duration.ofNanos(Math.max(0, bodyEnd - checkedOut)),
              Duration.ofNanos(commitEnded == 0 ? 0 : commitEnded - bodyEnd),
              failure,
              disposal.disposition(),
              Duration.ofNanos(Math.max(0, disposed - ended)),
              cleanupFailure,
              disposal.failure());
      try {
        observer.onTransaction(event);
      } catch (VirtualMachineError e) {
        throw e;
      } catch (Throwable e) {
        logObserverFailure(e);
      }
    }
  }

  /** For tests: the next observer failure is logged, whenever the last was. */
  static void logNextObserverFailure() {
    observerFailureLogged.set(System.nanoTime() - OBSERVER_LOG_INTERVAL_NANOS);
  }

  /** Logs an observer's failure, at most once a minute. */
  private static void logObserverFailure(Throwable error) {
    long now = System.nanoTime();
    long last = observerFailureLogged.get();
    if (now - last >= OBSERVER_LOG_INTERVAL_NANOS && observerFailureLogged.compareAndSet(last, now)) {
      log(Level.WARNING, "A TransactionObserver failed; ignored, and not logged again for a minute", error);
    }
  }

  /**
   * Every log of the guard's: a logger that throws (a filter, a handler) is ignored, so it can't skip a discard,
   * lose an event, or change a transaction's outcome.
   */
  private static void log(Level level, String message, Throwable error) {
    try {
      LOGGER.log(level, message, error);
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable e) {
      // Logging failed: nothing more to do, and the guard must go on
    }
  }
}
