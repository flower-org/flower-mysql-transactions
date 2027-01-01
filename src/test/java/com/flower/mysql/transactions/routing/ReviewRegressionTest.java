package com.flower.mysql.transactions.routing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.spi.connection.Connection;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Regressions for Codex's stage 1 reviews. First review: findings 1 to 4 (finding 5 is in {@link
 * EstablishmentStackTest}). Re-review: the deadline from the reservation, a failed close during eviction, and a failed
 * step accepted later. Third review: a late success after a failed close, an abort with the bound passed, and
 * concurrent step outcomes. Fourth review: a failed close arriving between a late success's counting and its disposal.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class ReviewRegressionTest {
  private static Vertx vertx;

  @BeforeAll
  static void start() {
    vertx = Vertx.vertx();
  }

  @AfterAll
  static void stop() {
    vertx.close().await();
  }

  private static Rig rig(int budget) {
    return new Rig(vertx.getOrCreateContext(), budget);
  }

  /**
   * Finding 1: the factory closes while an attempt is paused just before creating its client. The client created
   * after the close is closed too, never connects, and the permit is released.
   */
  @Test
  void aFactoryClosedJustBeforeClientCreationClosesThatClient() throws Exception {
    Rig rig = rig(1);
    CountDownLatch paused = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    rig.beforeClientCreation =
        () -> {
          paused.countDown();
          await(resume);
        };
    AtomicReference<Future<Connection>> connect = new AtomicReference<>();
    Thread connecting = new Thread(() -> connect.set(rig.connect("a")));
    connecting.start();
    assertTrue(paused.await(10, TimeUnit.SECONDS));

    rig.factory.close();
    assertEquals(1, rig.snapshot().live, "the attempt still holds its permit");
    resume.countDown();
    connecting.join(10_000);

    assertTrue(connect.get().failed());
    assertEquals(1, rig.clients.size());
    Rig.Client client = rig.clients.get(0);
    assertTrue(client.shutdownDone, "the client created after the close is closed");
    assertTrue(client.connects.isEmpty(), "and never connects");
    PhysicalLedger.Snapshot s = rig.snapshot();
    assertEquals(0, s.live, s::toString);
    assertEquals(0, s.clientsLive(), s::toString);
    assertEquals(0, rig.clock.pending(), "no deadline left behind");
  }

  /** Finding 1, earlier: the factory closes after the attempt is registered, before it begins creating a client. */
  @Test
  void aFactoryClosedBeforeClientCreationCreatesNoClient() {
    Rig rig = rig(1);
    rig.listener.onStarted = () -> rig.factory.close();
    Future<Connection> connect = rig.connect("a");

    assertTrue(connect.failed());
    assertTrue(rig.clients.isEmpty());
    assertEquals(0, rig.snapshot().live);
    assertEquals(0, rig.snapshot().clientsCreated);
  }

  /** Finding 1, later: closed after the client is published, before its connect: closed, and its connect refused. */
  @Test
  void aFactoryClosedAfterClientCreationClosesItsClient() {
    Rig rig = rig(1);
    rig.beforeClientCreation = () -> {};
    Future<Connection> connect = rig.connect("a");
    rig.factory.close();
    assertTrue(connect.failed());
    assertTrue(rig.last().shutdownDone);
    assertEquals(0, rig.snapshot().live);
    rig.checkAtRest();
  }

  /**
   * Finding 2: checkout admission racing an eviction of the same member, on two threads. Either the checkout is
   * admitted and nothing of its member is evicted while it's in progress, or the eviction began and the checkout is
   * refused; never both.
   */
  @Test
  void checkoutAdmissionIsAtomicWithEviction() throws Exception {
    Endpoint a = Rig.endpoint("a");
    int admitted = 0;
    int refused = 0;
    for (int round = 0; round < 2_000; round++) {
      Rig rig = rig(1);
      Connection idle = PhysicalLedgerTest.connectAndReturn(rig, "a");
      Rig.Socket socket = rig.socket(idle);
      socket.holdClose = true;
      AtomicBoolean evictedDuringCheckout = new AtomicBoolean();
      CyclicBarrier barrier = new CyclicBarrier(2);
      AtomicBoolean started = new AtomicBoolean();
      Thread evicting =
          new Thread(
              () -> {
                await(barrier);
                rig.connect("b"); // deferred: evicts a's idle connection, unless a's checkout is in progress
              });
      Thread checkout =
          new Thread(
              () -> {
                await(barrier);
                started.set(rig.ledger.tryStartCheckout(a));
              });
      evicting.start();
      checkout.start();
      evicting.join(10_000);
      checkout.join(10_000);

      if (started.get()) {
        admitted++;
        evictedDuringCheckout.set(socket.closeRequests > 0);
        assertFalse(evictedDuringCheckout.get(), "round " + round + ": evicted during an admitted checkout");
        rig.ledger.checkoutEnded(a);
        assertEquals(1, socket.closeRequests, "evicted once the checkout ended");
      } else {
        refused++;
        assertEquals(1, socket.closeRequests, "round " + round + ": refused only while evicting");
        assertEquals(0, rig.ledger.checkoutsInProgress(a));
      }
      socket.closeNow();
      rig.checkInvariant();
    }
    System.out.println("Admission race: " + admitted + " admitted, " + refused + " refused");
  }

  /**
   * Finding 3: the bound passes but its timer is delivered late; the connect then succeeds. Refused at acceptance
   * against the absolute deadline: never handed to the pool.
   */
  @Test
  void aSuccessAfterTheDeadlineIsRefusedEvenIfTheTimerIsLate() {
    Rig rig = rig(1);
    rig.closeFailsConnect = false;
    Future<Connection> connect = rig.connect("a");
    rig.clock.advanceWithoutTimers(Rig.ESTABLISHMENT);
    assertFalse(connect.isComplete(), "the timer hasn't run");

    Connection late = rig.last().succeed();
    assertTrue(connect.failed());
    assertInstanceOf(EstablishmentTimeoutException.class, connect.cause());
    assertTrue(rig.socket(late).closed);
    assertEquals(
        List.of("failed a:3306 #1 ESTABLISHMENT_TIMEOUT", "failed a:3306 #1 LATE_SUCCESS_REFUSED"),
        rig.listener.of("failed"));
    assertEquals(0, rig.listener.of("succeeded").size());
    assertEquals(0, rig.snapshot().live);

    rig.clock.runDue();
    assertEquals(2, rig.listener.of("failed").size(), "the late timer changes nothing");
    rig.checkAtRest();
  }

  /** Finding 3, just in time: a success a nanosecond before the deadline is accepted. */
  @Test
  void aSuccessJustBeforeTheDeadlineIsAccepted() {
    Rig rig = rig(1);
    Future<Connection> connect = rig.connect("a");
    rig.clock.advanceWithoutTimers(Rig.ESTABLISHMENT.minusNanos(1));
    rig.last().succeed();
    assertTrue(connect.succeeded());
    rig.clock.runDue();
    rig.clock.advance(Rig.ESTABLISHMENT);
    assertEquals(1, rig.snapshot().open);
  }

  /** Finding 3, for the step: done after the deadline, with its timer late: refused, and the connection closed. */
  @Test
  void aStepDoneAfterTheDeadlineIsRefusedEvenIfTheTimerIsLate() {
    Rig rig = new Rig(vertx.getOrCreateContext(), 1, true, true, AddressBook.NONE);
    Future<Connection> connect = rig.connect("a");
    Connection connection = rig.last().succeed();
    assertTrue(connect.succeeded());
    rig.clock.advanceWithoutTimers(Rig.ESTABLISHMENT);

    assertFalse(rig.ledger.markHookDone(connection));
    assertTrue(rig.socket(connection).closed);
    assertEquals(List.of("failed a:3306 #1 ESTABLISHMENT_TIMEOUT"), rig.listener.of("failed"));
    assertEquals(List.of("closed a:3306 #1 deliberate"), rig.listener.of("closed"));
    assertEquals(0, rig.snapshot().live);
    assertEquals(0, rig.snapshot().idle, "never idle");
    rig.clock.runDue();
    assertEquals(1, rig.listener.of("failed").size());
  }

  /** Finding 4: a client whose close fails keeps its permit, counted and reported; nothing else is released. */
  @Test
  void aFailedClientCloseKeepsThePermit() {
    checkCloseFailureKeepsThePermit(Rig.CloseOutcome.FAILS);
  }

  /** Finding 4: as a failed close, a close that throws. */
  @Test
  void aThrowingClientCloseKeepsThePermit() {
    checkCloseFailureKeepsThePermit(Rig.CloseOutcome.THROWS);
  }

  private void checkCloseFailureKeepsThePermit(Rig.CloseOutcome outcome) {
    Rig rig = rig(1);
    rig.closeOutcome = outcome;
    Future<Connection> connect = rig.connect("a");
    rig.last().fail("refused");
    assertTrue(connect.failed());

    PhysicalLedger.Snapshot s = rig.snapshot();
    assertEquals(1, s.live, "its channels may still be open: " + s);
    assertEquals(1, s.clientCloseFailures, s::toString);
    assertEquals(0, s.clientsClosed, s::toString);
    assertEquals(1, s.clientsLive(), s::toString);
    assertEquals(List.of("client-close-failed a:3306 #1"), rig.listener.of("client-close-failed"));
    rig.closeOutcome = Rig.CloseOutcome.SUCCEEDS;
    Future<Connection> next = rig.connect("b");
    assertEquals(1, rig.snapshot().deferred, "the budget still counts it");
    rig.clock.advance(Rig.CONNECTION_TIMEOUT);
    assertTrue(next.failed());
    assertEquals(1, rig.snapshot().live);
  }

  /**
   * Re-review 1: client creation takes 4 s of the 5 s bound, and the handshake then stalls. The bound still ends 5 s
   * after the reservation, not 5 s after the connect started.
   */
  @Test
  void theBoundRunsFromTheReservation() {
    Rig rig = rig(1);
    rig.beforeClientCreation = () -> rig.clock.advanceWithoutTimers(Duration.ofSeconds(4));
    Future<Connection> connect = rig.connect("a");
    assertEquals(1, rig.last().connects.size(), "1 s left: the connect starts");

    rig.clock.advance(Duration.ofSeconds(1).minusNanos(1));
    assertFalse(connect.isComplete());
    rig.clock.advance(Duration.ofNanos(1));
    assertTrue(connect.failed(), "at 5 s from the reservation");
    assertInstanceOf(EstablishmentTimeoutException.class, connect.cause());
    assertEquals(0, rig.snapshot().live);
    rig.checkAtRest();
  }

  /** Re-review 1: 4 s pass at the attempt's start notification, before its client exists: still 5 s from the reservation. */
  @Test
  void theBoundIncludesTimeBeforeClientCreation() {
    Rig rig = rig(1);
    rig.listener.onStarted = () -> rig.clock.advanceWithoutTimers(Duration.ofSeconds(4));
    Future<Connection> connect = rig.connect("a");
    rig.clock.advance(Duration.ofSeconds(1).minusNanos(1));
    assertFalse(connect.isComplete());
    rig.clock.advance(Duration.ofNanos(1));
    assertInstanceOf(EstablishmentTimeoutException.class, connect.cause());
  }

  /** Re-review 1: client creation takes the whole bound: the connect is never started, the client closed, released. */
  @Test
  void noConnectStartsOnceTheBoundHasPassed() {
    Rig rig = rig(1);
    rig.beforeClientCreation = () -> rig.clock.advanceWithoutTimers(Rig.ESTABLISHMENT);
    Future<Connection> connect = rig.connect("a");

    assertTrue(connect.failed());
    assertInstanceOf(EstablishmentTimeoutException.class, connect.cause());
    assertTrue(rig.last().connects.isEmpty(), "never connected");
    assertTrue(rig.last().shutdownDone);
    assertEquals(List.of("failed a:3306 #1 ESTABLISHMENT_TIMEOUT"), rig.listener.of("failed"));
    assertEquals(0, rig.snapshot().live);
    assertEquals(0, rig.clock.pending());
    rig.checkAtRest();
  }

  /** Re-review 1: a deferred connect's bound runs from its reservation, when it got its permit, not from its request. */
  @Test
  void aDeferredConnectsBoundRunsFromItsPermit() {
    Rig rig = rig(1);
    Connection held = PhysicalLedgerTest.connectAndBorrow(rig, "a");
    Future<Connection> deferred = rig.connect("b");
    rig.clock.advance(Duration.ofSeconds(4));
    rig.socket(held).closeNow();
    rig.clock.advance(Rig.ESTABLISHMENT.minusNanos(1));
    assertFalse(deferred.isComplete());
    rig.clock.advance(Duration.ofNanos(1));
    assertInstanceOf(EstablishmentTimeoutException.class, deferred.cause());
  }

  /**
   * Re-review 2, budget 3: an evicted connection whose client's close fails keeps its permit, but leaves eviction: its
   * member admits checkouts again, it's no longer counted as an eviction in progress, and the other permits stay usable.
   */
  @Test
  void aFailedCloseDuringEvictionDoesNotBlockItsMember() {
    Rig rig = rig(3);
    Endpoint a = Rig.endpoint("a");
    rig.closeOutcome = Rig.CloseOutcome.FAILS;
    Connection a1 = PhysicalLedgerTest.connectAndReturn(rig, "a");
    rig.closeOutcome = Rig.CloseOutcome.SUCCEEDS;
    Connection b1 = PhysicalLedgerTest.connectAndBorrow(rig, "b");
    rig.connect("b"); // reserved
    Future<Connection> c = rig.connect("c"); // deferred: evicts a1, whose client's close fails

    assertTrue(rig.socket(a1).closed);
    PhysicalLedger.Snapshot s = rig.snapshot();
    assertEquals(1, s.closeFailed, s::toString);
    assertEquals(0, s.evicting, s::toString);
    assertEquals(3, s.live, "a1's permit is kept: " + s);
    assertEquals(1, s.clientCloseFailures);
    assertFalse(rig.ledger.evicting(a));
    assertTrue(rig.ledger.tryStartCheckout(a), "its member isn't blocked");
    rig.ledger.checkoutEnded(a);
    assertFalse(rig.ledger.borrowed(a1), "never borrowable");
    assertFalse(rig.ledger.markHookDone(a1));
    rig.checkInvariant();

    // Both deferred connects count as demand: b1's return and b's failure start them
    Future<Connection> d = rig.connect("d");
    assertEquals(2, rig.snapshot().deferred);
    rig.ledger.returned(b1);
    assertTrue(rig.socket(b1).closed, "evicted for the demand, not held back by the failed eviction");
    rig.pending("b").fail("refused");
    assertEquals(0, rig.snapshot().deferred);
    rig.pending("c").succeed();
    rig.pending("d").succeed();
    assertTrue(c.succeeded());
    assertTrue(d.succeeded());
    assertEquals(3, rig.snapshot().live);
    assertEquals(1, rig.snapshot().closeFailed);
    rig.checkInvariant();
    rig.checkAtRest();
  }

  /**
   * Re-review 3: a failed step followed by markHookDone while the socket's close is still pending: refused, never
   * idle, released once the socket closes.
   */
  @Test
  void aFailedStepIsNeverAcceptedLater() {
    Rig rig = new Rig(vertx.getOrCreateContext(), 1, true, true, AddressBook.NONE);
    rig.connect("a");
    Connection connection = rig.last().succeed();
    Rig.Socket socket = rig.socket(connection);
    socket.holdClose = true;

    assertTrue(rig.ledger.stepFailed(connection, new RuntimeException("SET SESSION failed")));
    assertFalse(socket.closed, "its close is pending");
    assertFalse(rig.ledger.markHookDone(connection), "a failed step can't be accepted");
    assertFalse(rig.ledger.stepFailed(connection, new RuntimeException()), "nor fail twice");
    assertEquals(0, rig.snapshot().idle);
    assertFalse(rig.ledger.borrowed(connection), "a failed connection can't be borrowed");
    assertEquals(0, rig.snapshot().borrowed);
    rig.clock.advance(Rig.ESTABLISHMENT);
    assertEquals(List.of("failed a:3306 #1 STEP_FAILED"), rig.listener.of("failed"), "no timeout on top");

    socket.closeNow();
    assertEquals(0, rig.snapshot().live);
    assertEquals(List.of("closed a:3306 #1 deliberate"), rig.listener.of("closed"));
  }

  /**
   * Third review 1: the deadline passes, the client's close fails, and then the connect succeeds late. Close-failed is
   * terminal: the late socket is closed, and the entry is never also counted open.
   */
  @Test
  void aLateSuccessAfterAFailedCloseLeavesTheEntryCloseFailed() {
    Rig rig = rig(1);
    rig.closeOutcome = Rig.CloseOutcome.FAILS;
    rig.closeFailsConnect = false;
    Future<Connection> connect = rig.connect("a");
    rig.clock.advance(Rig.ESTABLISHMENT);
    assertTrue(connect.failed());
    assertEquals(1, rig.snapshot().closeFailed);

    Connection late = rig.last().succeed();
    assertTrue(rig.socket(late).closed, "the late socket is closed");
    PhysicalLedger.Snapshot s = rig.snapshot();
    assertEquals(0, s.reserved, s::toString);
    assertEquals(0, s.open, s::toString);
    assertEquals(1, s.closeFailed, s::toString);
    assertEquals(1, s.live, s::toString);
    assertEquals(null, rig.ledger.entryOf(late));
    assertFalse(rig.ledger.borrowed(late));
    assertFalse(rig.ledger.markHookDone(late));
    assertEquals(
        List.of("failed a:3306 #1 ESTABLISHMENT_TIMEOUT", "failed a:3306 #1 LATE_SUCCESS_REFUSED"),
        rig.listener.of("failed"));
    assertEquals(0, rig.listener.of("succeeded").size());
    rig.checkInvariant();
  }

  /**
   * Third review 2: the factory aborts during client creation, and the bound has passed too. The attempt is recorded
   * ended whichever is seen first: the client is closed, no connect starts, and the permit is released.
   */
  @Test
  void anAbortWithTheBoundPassedStillEndsTheAttempt() {
    Rig rig = rig(1);
    rig.beforeClientCreation =
        () -> {
          rig.clock.advanceWithoutTimers(Rig.ESTABLISHMENT.plusSeconds(1));
          rig.factory.close();
        };
    Future<Connection> connect = rig.connect("a");

    assertTrue(connect.failed());
    assertTrue(rig.last().connects.isEmpty(), "no connect started");
    assertTrue(rig.last().shutdownDone);
    PhysicalLedger.Snapshot s = rig.snapshot();
    assertEquals(0, s.live, s::toString);
    assertEquals(0, s.clientsLive(), s::toString);
    assertEquals(0, rig.clock.pending());
  }

  /**
   * Third review 3, deterministically: stepFailed arrives while markHookDone is deciding, i.e. during the attempt's
   * acceptance. It's refused: one outcome only, the successful one.
   */
  @Test
  void aStepFailureDuringTheSuccessDecisionIsRefused() {
    ManualClock clock = new ManualClock();
    RecordingListener listener = new RecordingListener();
    PhysicalLedger ledger =
        new PhysicalLedger(
            new PhysicalLedger.Settings(1, Rig.ESTABLISHMENT, Rig.CONNECT_TIMEOUT, Rig.CONNECTION_TIMEOUT, true),
            clock,
            listener);
    Object physical = new Object();
    AtomicBoolean failedDuringDecision = new AtomicBoolean(true);
    AtomicBoolean failedCallback = new AtomicBoolean();
    AtomicBoolean closed = new AtomicBoolean();
    ledger.request(
        Rig.endpoint("a"),
        new PhysicalLedger.Grant() {
          @Override
          public void start(PhysicalLedger.Entry entry) {
            ledger.opened(
                entry,
                physical,
                () -> closed.set(true),
                new PhysicalLedger.Step() {
                  @Override
                  public boolean done() {
                    // A concurrent failure, inside the decision
                    failedDuringDecision.set(ledger.stepFailed(physical, new RuntimeException("concurrent")));
                    return true;
                  }

                  @Override
                  public void failed(Throwable cause) {
                    failedCallback.set(true);
                  }
                },
                false);
          }

          @Override
          public void expire() {}
        });

    assertTrue(ledger.markHookDone(physical));
    assertFalse(failedDuringDecision.get(), "refused while the success is being decided");
    assertFalse(failedCallback.get());
    assertFalse(closed.get());
    assertFalse(ledger.stepFailed(physical, new RuntimeException()), "and after it");
    assertEquals(1, ledger.snapshot().idle);
  }

  /**
   * Third review 3, concurrently: markHookDone and stepFailed race on two threads. Exactly one wins, and the
   * connection ends in that state only.
   */
  @Test
  void concurrentStepOutcomesAreExclusive() throws Exception {
    int succeeded = 0;
    int failed = 0;
    for (int round = 0; round < 2_000; round++) {
      Rig rig = new Rig(vertx.getOrCreateContext(), 1, true, true, AddressBook.NONE);
      rig.connect("a");
      Connection connection = rig.last().succeed();
      Rig.Socket socket = rig.socket(connection);
      socket.holdClose = true;
      CyclicBarrier barrier = new CyclicBarrier(2);
      AtomicBoolean done = new AtomicBoolean();
      AtomicBoolean fail = new AtomicBoolean();
      Thread marking = new Thread(() -> {
        await(barrier);
        done.set(rig.ledger.markHookDone(connection));
      });
      Thread failing = new Thread(() -> {
        await(barrier);
        fail.set(rig.ledger.stepFailed(connection, new RuntimeException("race")));
      });
      marking.start();
      failing.start();
      marking.join(10_000);
      failing.join(10_000);

      String where = "round " + round + ": done " + done.get() + ", failed " + fail.get();
      assertTrue(done.get() != fail.get(), where + ": exactly one outcome");
      if (done.get()) {
        succeeded++;
        assertEquals(0, socket.closeRequests, where);
        assertEquals(0, rig.listener.of("failed").size(), where);
        assertEquals(1, rig.snapshot().idle, where);
        assertTrue(rig.ledger.borrowed(connection), where);
      } else {
        failed++;
        assertEquals(1, socket.closeRequests, where);
        assertEquals(List.of("failed a:3306 #1 STEP_FAILED"), rig.listener.of("failed"), where);
        assertEquals(0, rig.snapshot().idle, where);
        assertFalse(rig.ledger.borrowed(connection), where);
        assertFalse(rig.ledger.markHookDone(connection), where);
      }
      socket.closeNow();
      rig.checkInvariant();
    }
    System.out.println("Step outcome race: " + succeeded + " succeeded, " + failed + " failed");
  }

  /**
   * Fourth review: the deadline starts the client's shutdown; a late connection is counted open; then the shutdown
   * fails, taking the entry out of the open count, before the late success is disposed of. The socket is still closed,
   * deliberately, and the permit stays held.
   */
  @Test
  void aFailedCloseBetweenCountingAndDisposalStillClosesTheLateSocket() {
    Rig rig = rig(1);
    rig.closeFailsConnect = false;
    rig.shutdownAtOnce = false;
    Future<Connection> connect = rig.connect("a");
    Rig.Client client = rig.last();
    rig.clock.advance(Rig.ESTABLISHMENT);
    assertTrue(connect.failed());
    assertTrue(client.shutdownStarted);

    Connection late = rig.connection();
    Rig.Socket socket = rig.socket(late);
    socket.onWatch =
        () -> {
          socket.onWatch = () -> {};
          assertEquals(1, rig.snapshot().open, "counted open first");
          client.failShutdown();
          assertEquals(1, rig.snapshot().closeFailed, "then the failure took it out of the open count");
        };
    client.succeed(late);

    assertTrue(socket.closed, "closed directly, as the ledger no longer could");
    assertEquals(List.of("closed a:3306 #1 deliberate"), rig.listener.of("closed"));
    assertEquals(
        List.of("failed a:3306 #1 ESTABLISHMENT_TIMEOUT", "failed a:3306 #1 LATE_SUCCESS_REFUSED"),
        rig.listener.of("failed"));
    assertEquals(List.of("client-close-failed a:3306 #1"), rig.listener.of("client-close-failed"));
    PhysicalLedger.Snapshot s = rig.snapshot();
    assertEquals(1, s.live, "the permit is kept: " + s);
    assertEquals(1, s.closeFailed, s::toString);
    assertEquals(0, s.open, s::toString);
    assertEquals(0, s.reserved, s::toString);
    rig.checkInvariant();
  }

  private static void await(CountDownLatch latch) {
    try {
      if (!latch.await(10, TimeUnit.SECONDS)) {
        throw new AssertionError("latch timed out");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  private static void await(CyclicBarrier barrier) {
    try {
      barrier.await(10, TimeUnit.SECONDS);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }
}
