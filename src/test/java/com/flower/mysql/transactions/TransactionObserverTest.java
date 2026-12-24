package com.flower.mysql.transactions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Filter;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The observer without a database: a pool whose connections are refused, so every checkout fails. The outcomes with
 * a database are {@link GuardedTransactionsIT}'s.
 */
class TransactionObserverTest {
  private Vertx vertx;
  private Pool refused;

  @BeforeEach
  void setUp() {
    vertx = Vertx.vertx();
    // Port 1 on the loopback: nothing listens there, so connecting is refused at once
    refused =
        MySQLBuilder.pool()
            .with(new PoolOptions().setMaxSize(1))
            .connectingTo(new MySQLConnectOptions().setHost("127.0.0.1").setPort(1))
            .using(vertx)
            .build();
  }

  @AfterEach
  void tearDown() throws Exception {
    await(refused.close());
    await(vertx.close());
  }

  /** No connection: not started, not acquired, its body never run, and the caller gets the checkout's failure. */
  @Test
  void aFailedCheckoutIsNotStartedAndNotAcquired() {
    RecordingObserver observer = new RecordingObserver();
    AtomicBoolean ran = new AtomicBoolean();
    ExecutionException e =
        assertThrows(
            ExecutionException.class,
            () ->
                await(
                    GuardedTransactions.run(
                        refused,
                        "test.op",
                        observer,
                        conn -> {
                          ran.set(true);
                          return Future.succeededFuture();
                        })));

    TransactionEvent event = observer.single();
    assertEquals("test.op", event.operation());
    assertEquals(TransactionEvent.Outcome.NOT_STARTED, event.outcome());
    assertEquals(TransactionEvent.ConnectionDisposition.NOT_ACQUIRED, event.connection());
    assertSame(e.getCause(), event.failure());
    assertNull(event.cleanupFailure());
    assertNull(event.disposalFailure());
    assertTrue(event.checkout().compareTo(Duration.ZERO) > 0, "the checkout took time: " + event);
    assertEquals(Duration.ZERO, event.body());
    assertEquals(Duration.ZERO, event.commit());
    assertEquals(Duration.ZERO, event.cleanup());
    assertFalse(ran.get(), "the body never ran");
  }

  /** An observer that throws changes nothing: the caller gets the same failure as without it. */
  @Test
  void anObserverThatThrowsChangesNothing() throws Exception {
    TransactionObserver throwing =
        new TransactionObserver() {
          @Override
          public void onTransaction(TransactionEvent event) {
            throw new IllegalStateException("the observer's own failure");
          }
        };
    ExecutionException withObserver =
        assertThrows(
            ExecutionException.class,
            () -> await(GuardedTransactions.run(refused, "test.op", throwing, conn -> Future.succeededFuture())));
    ExecutionException without =
        assertThrows(
            ExecutionException.class,
            () -> await(GuardedTransactions.run(refused, conn -> Future.succeededFuture())));
    assertEquals(without.getCause().getClass(), withObserver.getCause().getClass());
    assertFalse(
        String.valueOf(withObserver.getCause().getMessage()).contains("the observer's own failure"),
        "the checkout's failure, not the observer's: " + withObserver.getCause());
  }

  /**
   * An observer that throws, and a logger that throws when that's logged: the caller still gets the checkout's
   * failure, never the logger's.
   */
  @Test
  void anObserverThatThrowsWithALoggerThatThrowsChangesNothing() {
    Logger logger = Logger.getLogger(GuardedTransactions.class.getName());
    Filter filter = logger.getFilter();
    logger.setFilter(
        record -> {
          throw new IllegalStateException("logger failed");
        });
    GuardedTransactions.logNextObserverFailure();
    try {
      ExecutionException e =
          assertThrows(
              ExecutionException.class,
              () ->
                  await(
                      GuardedTransactions.run(
                          refused,
                          "test.op",
                          new TransactionObserver() {
                            @Override
                            public void onTransaction(TransactionEvent event) {
                              throw new IllegalStateException("the observer's own failure");
                            }
                          },
                          conn -> Future.succeededFuture())));
      String message = String.valueOf(e.getCause().getMessage());
      assertFalse(
          message.contains("logger failed") || message.contains("the observer's own failure"),
          "the checkout's failure, not the observer's or the logger's: " + e.getCause());
    } finally {
      logger.setFilter(filter);
    }
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }
}
