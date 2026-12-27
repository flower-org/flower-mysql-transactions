package com.flower.mysql.transactions;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.sqlclient.Cursor;
import io.vertx.sqlclient.PrepareOptions;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.PreparedStatement;
import io.vertx.sqlclient.Query;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.RowStream;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.SqlResult;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.Tuple;
import io.vertx.sqlclient.spi.DatabaseMetadata;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collector;
import javax.annotation.Nullable;

/**
 * The connection a guarded transaction's body gets (FIX-11), in place of Vert.x's transaction, which the guard no
 * longer begins: the guard sends {@code BEGIN} and {@code COMMIT} itself, packed with its other statements.
 *
 * <p>It does what the Vert.x transaction did for the body, and a little more:
 *
 * <ul>
 *   <li>Once the body has ended, nothing more of it runs: a statement executed later is refused, so it can't run after
 *       the COMMIT, or after the connection went back to the pool. Those already executing are waited for before the
 *       guard goes on, as Vert.x waited before its COMMIT.
 *   <li>{@link #close} is refused, and fails the transaction: the guard rolls it back, and gives the connection back
 *       clean. Vert.x rolled back and gave the connection back, the guard's statements still to come on it.
 *   <li>{@link GuardedTransactions#inTransaction} is true for it while the body runs, and only then.
 * </ul>
 *
 * <p>{@link #closeHandler} reaches the connection, as Ephemra's hooks set and clear one; and {@link
 * PhysicalConnections#close} closes the connection underneath. A statement {@link #prepare}d is run and closed
 * through the same gate; its cursors and streams, and an exception handler, aren't supported.
 */
final class GuardedConnection implements SqlConnection {
  private static final String ENDED = "The guarded transaction's body has ended: nothing more of it may run";

  private final SqlConnection connection;
  /** Whether the body may run statements: until it ends. Never again after: a diagnosis gets a connection of its own. */
  private boolean open = true;
  /** Statements executing, admitted while open. */
  private int executing;
  /** Completed once nothing admitted is executing any more, if {@link #end} is waiting for that. */
  @Nullable private Promise<Void> drained;
  private boolean closeAttempted;

  GuardedConnection(SqlConnection connection) {
    this.connection = Objects.requireNonNull(connection, "connection");
  }

  /** The connection underneath: the guard's, for its own statements. */
  SqlConnection connection() {
    return connection;
  }

  /** Whether the body may still run statements on it. */
  synchronized boolean isOpen() {
    return open;
  }

  /** Whether the body tried to close it. */
  synchronized boolean closeAttempted() {
    return closeAttempted;
  }

  /**
   * Refuses whatever the body executes from now on. Completes once nothing it executed before is still executing;
   * never fails.
   */
  Future<Void> end() {
    synchronized (this) {
      open = false;
      if (executing == 0) {
        return Future.succeededFuture();
      }
      if (drained == null) {
        drained = Promise.promise();
      }
      return drained.future();
    }
  }

  /** Runs {@code execution} if the body may still run statements; refuses it otherwise. */
  private <T> Future<T> admit(Supplier<Future<T>> execution) {
    synchronized (this) {
      if (!open) {
        return Future.failedFuture(new IllegalStateException(ENDED));
      }
      executing++;
    }
    Future<T> executed;
    try {
      executed = Objects.requireNonNull(execution.get(), "no Future");
    } catch (Throwable e) {
      // Errors too, as GuardedTransactions.call: the count must balance, or the guard waits forever
      executed = Future.failedFuture(e);
    }
    return executed.andThen(ignored -> executed());
  }

  private void executed() {
    Promise<Void> done = null;
    synchronized (this) {
      executing--;
      if (executing == 0 && drained != null) {
        done = drained;
        drained = null;
      }
    }
    if (done != null) {
      done.complete();
    }
  }

  @Override
  public Query<RowSet<Row>> query(String sql) {
    return new GuardedQuery<>(connection.query(sql));
  }

  @Override
  public PreparedQuery<RowSet<Row>> preparedQuery(String sql) {
    return new GuardedPreparedQuery<>(connection.preparedQuery(sql));
  }

  @Override
  public PreparedQuery<RowSet<Row>> preparedQuery(String sql, PrepareOptions options) {
    return new GuardedPreparedQuery<>(connection.preparedQuery(sql, options));
  }

  /** Refused: the guard closes it. The transaction fails, and is rolled back. */
  @Override
  public Future<Void> close() {
    synchronized (this) {
      closeAttempted = true;
    }
    return Future.failedFuture(
        new IllegalStateException(
            "A guarded transaction's connection is the guard's to close: the transaction is rolled back"));
  }

  @Override
  public Future<PreparedStatement> prepare(String sql) {
    return admit(() -> connection.prepare(sql)).map(GuardedStatement::new);
  }

  @Override
  public Future<PreparedStatement> prepare(String sql, PrepareOptions options) {
    return admit(() -> connection.prepare(sql, options)).map(GuardedStatement::new);
  }

  /** Not supported: it would stay set on the pooled connection. */
  @Override
  public SqlConnection exceptionHandler(Handler<Throwable> handler) {
    throw unsupported("exceptionHandler");
  }

  /** Set on the connection underneath, as Ephemra's hooks do, which clear it before the transaction ends. */
  @Override
  public SqlConnection closeHandler(Handler<Void> handler) {
    connection.closeHandler(handler);
    return this;
  }

  /** Refused: the body is in the guard's transaction already. */
  @Override
  public Future<Transaction> begin() {
    return Future.failedFuture(new IllegalStateException("Already in a guarded transaction"));
  }

  /** None: the guard's transaction isn't Vert.x's. See {@link GuardedTransactions#inTransaction}. */
  @Override
  @Nullable
  public Transaction transaction() {
    return null;
  }

  @Override
  public boolean isSSL() {
    return connection.isSSL();
  }

  @Override
  public DatabaseMetadata databaseMetadata() {
    return connection.databaseMetadata();
  }

  private static UnsupportedOperationException unsupported(String what) {
    return new UnsupportedOperationException(what + " isn't supported in a guarded transaction");
  }

  /** A statement prepared by the body: run, and closed, through the gate. */
  private final class GuardedStatement implements PreparedStatement {
    private final PreparedStatement statement;

    GuardedStatement(PreparedStatement statement) {
      this.statement = statement;
    }

    @Override
    public PreparedQuery<RowSet<Row>> query() {
      return new GuardedPreparedQuery<>(statement.query());
    }

    @Override
    public Cursor cursor(Tuple args) {
      throw unsupported("A prepared statement's cursor");
    }

    @Override
    public RowStream<Row> createStream(int fetch, Tuple args) {
      throw unsupported("A prepared statement's stream");
    }

    @Override
    public Future<Void> close() {
      return admit(statement::close);
    }
  }

  private final class GuardedQuery<T> implements Query<T> {
    private final Query<T> query;

    GuardedQuery(Query<T> query) {
      this.query = query;
    }

    @Override
    public Future<T> execute() {
      return admit(query::execute);
    }

    @Override
    public <R> Query<SqlResult<R>> collecting(Collector<Row, ?, R> collector) {
      return new GuardedQuery<>(query.collecting(collector));
    }

    @Override
    public <U> Query<RowSet<U>> mapping(Function<Row, U> mapper) {
      return new GuardedQuery<>(query.mapping(mapper));
    }
  }

  private final class GuardedPreparedQuery<T> implements PreparedQuery<T> {
    private final PreparedQuery<T> query;

    GuardedPreparedQuery(PreparedQuery<T> query) {
      this.query = query;
    }

    @Override
    public Future<T> execute() {
      return admit(query::execute);
    }

    @Override
    public Future<T> execute(Tuple tuple) {
      return admit(() -> query.execute(tuple));
    }

    @Override
    public Future<T> executeBatch(List<Tuple> batch) {
      return admit(() -> query.executeBatch(batch));
    }

    @Override
    public <R> PreparedQuery<SqlResult<R>> collecting(Collector<Row, ?, R> collector) {
      return new GuardedPreparedQuery<>(query.collecting(collector));
    }

    @Override
    public <U> PreparedQuery<RowSet<U>> mapping(Function<Row, U> mapper) {
      return new GuardedPreparedQuery<>(query.mapping(mapper));
    }
  }
}
