package com.flower.mysql.transactions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.Future;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.Query;
import io.vertx.sqlclient.SqlConnection;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** {@link GuardedConnection}'s count of executing statements, against a connection that throws instead of executing. */
@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class GuardedConnectionTest {
  private static final String THROWS = "THROWS";
  private static final AssertionError THROWN = new AssertionError("thrown synchronously");

  private final List<String> sent = new CopyOnWriteArrayList<>();

  /** A statement whose execution throws an Error, not a RuntimeException: failed, and not counted as executing. */
  @Test
  void anErrorThrownExecutingIsAFailureAndLeavesNothingExecuting() {
    GuardedConnection guarded = new GuardedConnection(connection());
    Future<?> executed = guarded.query(THROWS).execute();
    assertTrue(executed.failed());
    assertSame(THROWN, executed.cause());
    assertTrue(guarded.end().succeeded(), "nothing left executing");
  }

  /** Through the whole guard: the transaction fails with the Error, rolls back, and gives its connection back. */
  @Test
  void anErrorThrownByTheBodysStatementRollsTheTransactionBack() throws Exception {
    RecordingObserver observer = new RecordingObserver();
    Future<Void> run =
        GuardedTransactions.run(pool(), "op", observer, conn -> conn.query(THROWS).execute().mapEmpty());
    Throwable failure =
        run.toCompletionStage().toCompletableFuture().handle((ignored, error) -> error).get(10, TimeUnit.SECONDS);
    assertSame(THROWN, failure);
    assertEquals(List.of(GuardedTransactions.PROLOGUE, GuardedTransactions.CLEANUP), sent, "rolled back: " + sent);
    assertEquals(TransactionEvent.ConnectionDisposition.RETURNED, observer.single().connection());
    assertFalse(sent.contains(GuardedTransactions.EPILOGUE));
  }

  private Pool pool() {
    SqlConnection connection = connection();
    return fake(
        Pool.class,
        (proxy, method, args) -> {
          if (method.getName().equals("getConnection")) {
            return Future.succeededFuture(connection);
          }
          throw new UnsupportedOperationException(method.toString());
        });
  }

  /** Executes every statement but {@link #THROWS}, which throws {@link #THROWN} as it's executed. */
  private SqlConnection connection() {
    return fake(
        SqlConnection.class,
        (proxy, method, args) -> {
          switch (method.getName()) {
            case "query":
            case "preparedQuery":
              String sql = (String) args[0];
              Class<?> type = method.getName().equals("query") ? Query.class : PreparedQuery.class;
              return fake(
                  type,
                  (q, m, a) -> {
                    if (!m.getName().equals("execute")) {
                      throw new UnsupportedOperationException(m.toString());
                    }
                    if (sql.equals(THROWS)) {
                      throw THROWN;
                    }
                    sent.add(sql);
                    return Future.succeededFuture();
                  });
            case "close":
              return Future.succeededFuture();
            default:
              throw new UnsupportedOperationException(method.toString());
          }
        });
  }

  private static <T> T fake(Class<T> type, InvocationHandler handler) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
  }
}
