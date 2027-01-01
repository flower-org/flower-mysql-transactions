package com.flower.mysql.transactions.routing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.net.NetClientOptions;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.SslMode;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.spi.connection.Connection;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The establishment bound and the per-attempt lifecycle, over scripted attempts: E6–E9, E11–E16 and E18 of the design
 * (§13). The cases that need a real TCP client are in {@link EstablishmentStackTest}.
 */
class EstablishmentTest {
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

  /** Each attempt has a client of its own, with the connect timeout clamped, never raised. */
  @Test
  void eachAttemptHasItsOwnClientWithAClampedConnectTimeout() {
    Rig rig = rig(2);
    rig.connect("a");
    rig.connect("a");
    assertEquals(2, rig.clients.size());
    assertEquals(Rig.CONNECT_TIMEOUT.toMillis(), rig.clients.get(0).transport.getConnectTimeout());

    Rig shorter = rig(1);
    NetClientOptions transport = new NetClientOptions().setConnectTimeout(500);
    AttributingConnectionFactory factory =
        new AttributingConnectionFactory(
            shorter.ledger, AddressBook.NONE, transport, options -> shorter.factory, c -> null, false);
    assertEquals(500, factory.attemptTransport().getConnectTimeout());
  }

  /** E6: connect() throws: failed, released, its client closed, attributed to its endpoint. */
  @Test
  void aConnectThatThrowsIsReleasedAndAttributed() {
    Rig rig = rig(1);
    rig.throwOnConnect = new IllegalArgumentException("bad options");
    Future<Connection> connect = rig.connect("a");

    assertTrue(connect.failed());
    assertEquals(List.of("failed a:3306 #1 SYNCHRONOUS_FAILURE"), rig.listener.of("failed"));
    assertTrue(rig.last().shutdownDone);
    assertEquals(0, rig.snapshot().live);
    assertEquals(0, rig.clock.pending(), "its deadline cancelled");
    rig.checkAtRest();
  }

  /** E7: the underlying factory fails at once (e.g. a bad SSL mode): failed, released, the cause kept. */
  @Test
  void anImmediatelyFailedConnectIsReleased() {
    Rig rig = rig(1);
    Future<Connection> connect = rig.connect("a");
    rig.pending("a").fail("Trust options must be specified");

    assertTrue(connect.failed());
    assertEquals("Trust options must be specified", connect.cause().getMessage());
    assertEquals(List.of("failed a:3306 #1 CONNECT_FAILED"), rig.listener.of("failed"));
    assertEquals(0, rig.snapshot().live);
    rig.checkAtRest();
  }

  /** E8: the router's establishment step fails: closed deliberately, released by its close, counted a failure. */
  @Test
  void aFailedEstablishmentStepClosesTheConnection() {
    Rig rig = new Rig(vertx.getOrCreateContext(), 1, true, true, AddressBook.NONE);
    Future<Connection> connect = rig.connect("a");
    Connection connection = rig.pending("a").succeed();
    assertTrue(connect.succeeded());
    assertEquals(0, rig.snapshot().idle, "not idle before its step is done");

    assertTrue(rig.ledger.stepFailed(connection, new RuntimeException("SET SESSION failed")));
    assertEquals(List.of("failed a:3306 #1 STEP_FAILED"), rig.listener.of("failed"));
    assertEquals(List.of("closed a:3306 #1 deliberate"), rig.listener.of("closed"));
    assertEquals(0, rig.snapshot().live);
    assertEquals(0, rig.clock.pending());
    rig.checkAtRest();
  }

  /** E9: the step never ends (e.g. a connect handler that never returns the connection): closed at E, released. */
  @Test
  void aStepThatNeverEndsIsClosedAtTheDeadline() {
    Rig rig = new Rig(vertx.getOrCreateContext(), 1, true, true, AddressBook.NONE);
    rig.connect("a");
    Connection connection = rig.pending("a").succeed();

    rig.clock.advance(Rig.ESTABLISHMENT.minusMillis(1));
    assertFalse(rig.socket(connection).closed);
    rig.clock.advance(Duration.ofMillis(1));
    assertTrue(rig.socket(connection).closed);
    assertEquals(List.of("failed a:3306 #1 ESTABLISHMENT_TIMEOUT"), rig.listener.of("failed"));
    assertEquals(List.of("closed a:3306 #1 deliberate"), rig.listener.of("closed"));
    assertEquals(0, rig.snapshot().live);
    assertFalse(rig.ledger.stepFailed(connection, new RuntimeException()), "released");
  }

  /** A step done in time cancels the deadline; the connection becomes idle. */
  @Test
  void aStepDoneInTimeKeepsTheConnection() {
    Rig rig = new Rig(vertx.getOrCreateContext(), 1, true, true, AddressBook.NONE);
    rig.connect("a");
    Connection connection = rig.pending("a").succeed();
    assertTrue(rig.ledger.markHookDone(connection));
    rig.clock.advance(Rig.ESTABLISHMENT.multipliedBy(2));
    assertFalse(rig.socket(connection).closed);
    assertEquals(1, rig.snapshot().idle);
    assertFalse(rig.ledger.stepFailed(connection, new RuntimeException()), "its step already ended");
  }

  /** The deadline passes while connecting: the pool is told at E, and the client's shutdown starts. */
  @Test
  void theDeadlineFailsTheConnectAndClosesItsClient() {
    Rig rig = rig(1);
    Future<Connection> connect = rig.connect("a");
    rig.clock.advance(Rig.ESTABLISHMENT.minusMillis(1));
    assertFalse(connect.isComplete());

    rig.clock.advance(Duration.ofMillis(1));
    assertTrue(connect.failed());
    assertInstanceOf(EstablishmentTimeoutException.class, connect.cause());
    assertEquals(Rig.endpoint("a"), ((EstablishmentTimeoutException) connect.cause()).endpoint());
    assertTrue(rig.last().shutdownStarted);
    assertEquals(List.of("failed a:3306 #1 ESTABLISHMENT_TIMEOUT"), rig.listener.of("failed"));
    assertEquals(0, rig.snapshot().live);
    rig.checkAtRest();
  }

  /** E11: the deadline has fired, but the client's shutdown hasn't completed: the permit is still held. */
  @Test
  void thePermitIsHeldUntilTheShutdownCompletes() {
    Rig rig = rig(1);
    rig.shutdownAtOnce = false;
    Future<Connection> connect = rig.connect("a");
    Future<Connection> waiting = rig.connect("b");
    Rig.Client client = rig.last();

    rig.clock.advance(Rig.ESTABLISHMENT);
    assertTrue(connect.failed(), "the pool is told at E");
    assertTrue(client.connect.future().failed(), "the close failed the connect");
    assertEquals(1, rig.snapshot().live, "still held: the shutdown hasn't completed");
    assertFalse(waiting.isComplete());
    assertEquals(1, rig.clients.size(), "b not started");
    rig.checkInvariant();

    client.finishShutdown();
    assertEquals(1, rig.snapshot().releases);
    assertEquals(2, rig.clients.size(), "b started");
    rig.checkInvariant();
  }

  /** E11, the other order: the shutdown completes first, the connect's failure arrives later. */
  @Test
  void thePermitIsHeldUntilTheConnectHasFailed() {
    Rig rig = rig(1);
    rig.closeFailsConnect = false;
    rig.connect("a");
    Rig.Client client = rig.last();

    rig.clock.advance(Rig.ESTABLISHMENT);
    assertTrue(client.shutdownDone);
    assertEquals(1, rig.snapshot().live, "its connect might still complete");
    rig.checkInvariant();
    client.fail("channel closed");
    assertEquals(0, rig.snapshot().live);
    assertEquals(1, rig.listener.of("failed").size(), "reported once, as the timeout");
    rig.checkAtRest();
  }

  /** E12: the connect succeeds after the deadline: never handed over; closed deliberately; released after both. */
  @Test
  void aLateSuccessIsRefused() {
    Rig rig = rig(1);
    rig.closeFailsConnect = false;
    rig.shutdownAtOnce = false;
    Future<Connection> connect = rig.connect("a");
    Rig.Client client = rig.last();
    rig.clock.advance(Rig.ESTABLISHMENT);
    assertTrue(connect.failed());

    Connection late = client.succeed();
    assertInstanceOf(EstablishmentTimeoutException.class, connect.cause(), "the pool never sees it");
    assertTrue(rig.socket(late).closed);
    assertEquals(
        List.of("failed a:3306 #1 ESTABLISHMENT_TIMEOUT", "failed a:3306 #1 LATE_SUCCESS_REFUSED"),
        rig.listener.of("failed"));
    assertEquals(List.of("closed a:3306 #1 deliberate"), rig.listener.of("closed"));
    assertEquals(0, rig.snapshot().idle, "never idle, so never evictable or pooled");
    assertEquals(1, rig.snapshot().live, "its client's shutdown hasn't completed");
    rig.checkInvariant();
    client.finishShutdown();
    assertEquals(0, rig.snapshot().live);
    assertEquals(0, rig.listener.of("succeeded").size());
    rig.checkAtRest();
  }

  /** E13: a connect that completes after its client's close fails, and is released once, after both conditions. */
  @Test
  void aConnectCompletingAfterTheCloseFailsAndIsReleasedOnce() {
    Rig rig = rig(1);
    rig.shutdownAtOnce = false;
    rig.connect("a");
    Rig.Client client = rig.last();
    rig.clock.advance(Rig.ESTABLISHMENT);

    // The closed client's group closes the channel on arrival, so the connect fails
    assertTrue(client.connect.future().failed());
    client.finishShutdown();
    assertEquals(1, rig.snapshot().releases);
    rig.clock.advance(Rig.ESTABLISHMENT);
    assertEquals(1, rig.snapshot().releases);
    rig.checkAtRest();
  }

  /** E14: a TLS fallback starting after the client's close is refused by it: one release. */
  @Test
  void aFallbackAfterTheCloseIsRefused() {
    Rig rig = rig(1);
    rig.closeFailsConnect = false;
    Future<Connection> connect = rig.connect("a");
    Rig.Client client = rig.last();
    rig.clock.advance(Rig.ESTABLISHMENT);

    // The fallback's second connect, on the same client, after its close
    Future<Connection> fallback = client.connect(vertx.getOrCreateContext(), Rig.options("a"));
    assertTrue(fallback.failed());
    client.fail("TLS refused, fallback refused");
    assertTrue(connect.failed());
    assertEquals(1, rig.snapshot().releases);
    rig.checkAtRest();
  }

  /** The factory closing aborts its attempts in progress, and refuses new ones. */
  @Test
  void closingTheFactoryAbortsAttempts() {
    Rig rig = rig(2);
    Future<Connection> connecting = rig.connect("a");
    Future<Connection> open = rig.connect("b");
    Connection kept = rig.pending("b").succeed();
    assertTrue(open.succeeded());

    rig.factory.close();
    assertTrue(connecting.failed());
    assertFalse(rig.socket(kept).closed, "open connections are the pool's to close");
    assertTrue(rig.connect("a").failed());
    assertEquals(1, rig.snapshot().live);
    rig.checkAtRest();
  }

  /** E15: an endpoint given by host name is connected by its address from the address book, outside the attempt. */
  @Test
  void anAttemptConnectsToTheResolvedAddress() {
    AddressBook.Fixed book = new AddressBook.Fixed().put(Rig.endpoint("db1.example"), "10.0.0.7");
    Rig rig = new Rig(vertx.getOrCreateContext(), 1, true, false, book);
    rig.connect("db1.example");
    MySQLConnectOptions sent = rig.last().connects.get(0);
    assertEquals("10.0.0.7", sent.getHost());
    assertEquals(3306, sent.getPort());
    rig.last().succeed();
    assertEquals(List.of("succeeded db1.example:3306 #1"), rig.listener.of("succeeded"), "attributed by endpoint");

    // Not in the book: by host name, resolved inside the attempt
    MySQLConnectOptions unknown = Rig.options("db2.example");
    assertSame(unknown, rig.factory.attemptOptions(unknown));
    // Host-name-verified TLS keeps the host name, which the verification needs
    MySQLConnectOptions verified = Rig.options("db1.example").setSslMode(SslMode.VERIFY_IDENTITY);
    assertSame(verified, rig.factory.attemptOptions(verified));
    // Other TLS modes connect by the address
    MySQLConnectOptions required = Rig.options("db1.example").setSslMode(SslMode.REQUIRED);
    assertEquals("10.0.0.7", rig.factory.attemptOptions(required).getHost());
    assertEquals(SslMode.REQUIRED, rig.factory.attemptOptions(required).getSslMode());
  }

  /** E16: a move to another member starts only if the clamped connect timeout still fits in the caller's deadline. */
  @Test
  void aMoveNeedsEnoughOfTheDeadlineLeft() {
    ManualClock clock = new ManualClock();
    CheckoutDeadline deadline = CheckoutDeadline.start(clock, Rig.CONNECTION_TIMEOUT);
    assertTrue(deadline.allowsMove(Rig.CONNECT_TIMEOUT));
    clock.advance(Rig.CONNECTION_TIMEOUT.minus(Rig.CONNECT_TIMEOUT));
    assertTrue(deadline.allowsMove(Rig.CONNECT_TIMEOUT), "exactly enough");
    clock.advance(Duration.ofMillis(1));
    assertFalse(deadline.allowsMove(Rig.CONNECT_TIMEOUT));
    assertEquals(Rig.CONNECT_TIMEOUT.minusMillis(1), deadline.remaining());
    assertFalse(deadline.passed());
    clock.advance(Rig.CONNECT_TIMEOUT);
    assertTrue(deadline.passed());
    assertEquals(Duration.ZERO, deadline.remaining(), "never extended, never negative");
  }

  /** A pool must fit its ledger: maxSize within the budget, and the same connection timeout. */
  @Test
  void aPoolMustFitItsLedger() {
    PhysicalLedger.Settings settings =
        new PhysicalLedger.Settings(4, Rig.ESTABLISHMENT, Rig.CONNECT_TIMEOUT, Rig.CONNECTION_TIMEOUT, true);
    PoolOptions fits = new PoolOptions().setMaxSize(4).setConnectionTimeout(10).setConnectionTimeoutUnit(TimeUnit.SECONDS);
    AttributingMySQLDriver.check(fits, settings);
    assertThrows(
        IllegalArgumentException.class,
        () -> AttributingMySQLDriver.check(new PoolOptions(fits).setMaxSize(5), settings));
    assertThrows(
        IllegalArgumentException.class,
        () -> AttributingMySQLDriver.check(new PoolOptions(fits).setConnectionTimeout(30), settings));
  }

  /** E18: repeated churn of connects, failures, timeouts, evictions and closes: at rest, clients live = reserved + open. */
  @Test
  void churnLeavesNoClientBehind() {
    Random random = new Random(18);
    Rig rig = rig(3);
    for (int round = 0; round < 2_000; round++) {
      String host = "m" + random.nextInt(3);
      int action = random.nextInt(6);
      if (action == 0) {
        rig.connect(host);
      } else if (action == 1) {
        rig.clients.stream().filter(Rig.Client::connecting).findAny().ifPresent(Rig.Client::succeed);
      } else if (action == 2) {
        rig.clients.stream().filter(Rig.Client::connecting).findAny().ifPresent(c -> c.fail("refused"));
      } else if (action == 3) {
        rig.clock.advance(Duration.ofMillis(random.nextInt(3_000)));
      } else if (action == 4) {
        rig.sockets.values().stream().filter(s -> !s.closed && s.handedOut).findAny().ifPresent(Rig.Socket::closeNow);
      } else {
        rig.ledger.evictIdle(Rig.endpoint(host));
        rig.ledger.retainIdle(Rig.endpoint(host));
      }
      rig.checkInvariant();
      rig.checkAtRest();
    }
    rig.sockets.values().forEach(Rig.Socket::closeNow);
    rig.clock.advance(Rig.CONNECTION_TIMEOUT.multipliedBy(2));
    rig.sockets.values().forEach(Rig.Socket::closeNow);
    PhysicalLedger.Snapshot end = rig.snapshot();
    assertEquals(0, end.live, end::toString);
    assertEquals(0, end.clientsLive(), end::toString);
    assertEquals(end.attempts, end.releases);
    assertTrue(end.attempts > 100, end::toString);
  }
}
