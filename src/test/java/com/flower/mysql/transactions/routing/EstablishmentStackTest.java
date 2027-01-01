package com.flower.mysql.transactions.routing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.mysql.transactions.PhysicalConnections;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetClientOptions;
import io.vertx.core.net.NetSocket;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.SslMode;
import io.vertx.sqlclient.ClientBuilder;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlConnection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The establishment bound with Vert.x's real TCP client and MySQL connection factory, against an in-process stub
 * server: E1–E3, E9, E13, E14 and E17 of the design (§13), B8, and a pool working as usual. No database.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class EstablishmentStackTest {
  private static final Duration ESTABLISHMENT = Duration.ofMillis(600);
  private static final Duration CONNECT_TIMEOUT = Duration.ofMillis(400);
  private static final Duration CONNECTION_TIMEOUT = Duration.ofSeconds(3);

  private Vertx vertx;
  private final List<StubServer> stubs = new ArrayList<>();
  private final List<Pool> pools = new ArrayList<>();
  private final RecordingListener listener = new RecordingListener();

  @BeforeEach
  void start() {
    vertx = Vertx.vertx();
  }

  @AfterEach
  void stop() {
    pools.forEach(p -> p.close().await());
    stubs.forEach(StubServer::stop);
    vertx.close().await();
  }

  private StubServer stub(StubServer.Behaviour otherwise, StubServer.Behaviour... first) {
    StubServer stub = StubServer.start(vertx, otherwise, first);
    stubs.add(stub);
    return stub;
  }

  private PhysicalLedger ledger(int budget, Duration connectionTimeout) {
    return new PhysicalLedger(
        new PhysicalLedger.Settings(budget, ESTABLISHMENT, CONNECT_TIMEOUT, connectionTimeout, false),
        RoutingClock.of(vertx),
        listener);
  }

  private Pool pool(PhysicalLedger ledger, StubServer stub, int maxSize, boolean awaitStep, SslMode sslMode) {
    return pool(ledger, stub, maxSize, awaitStep, sslMode, null);
  }

  private Pool pool(
      PhysicalLedger ledger,
      StubServer stub,
      int maxSize,
      boolean awaitStep,
      SslMode sslMode,
      @javax.annotation.Nullable io.vertx.core.Handler<SqlConnection> connectHandler) {
    Duration timeout = ledger.settings().connectionTimeout();
    ClientBuilder<Pool> builder = ClientBuilder.pool(new AttributingMySQLDriver(ledger, AddressBook.NONE, awaitStep));
    if (connectHandler != null) {
      builder = builder.withConnectHandler(connectHandler);
    }
    Pool pool =
        builder
            .with(
                new PoolOptions()
                    .setMaxSize(maxSize)
                    .setConnectionTimeout((int) timeout.toMillis())
                    .setConnectionTimeoutUnit(TimeUnit.MILLISECONDS))
            .connectingTo(
                new MySQLConnectOptions()
                    .setHost("127.0.0.1")
                    .setPort(stub.port())
                    .setUser("user")
                    .setPassword("")
                    .setSslMode(sslMode))
            .using(vertx)
            .build();
    pools.add(pool);
    return pool;
  }

  private Pool pool(PhysicalLedger ledger, StubServer stub) {
    return pool(ledger, stub, 1, false, SslMode.DISABLED);
  }

  /** A pool built with the driver works as usual: connects, queries, returns, and releases everything on close. */
  @Test
  void aPoolWorksAsUsual() {
    StubServer stub = stub(StubServer.Behaviour.NORMAL);
    PhysicalLedger ledger = ledger(2, CONNECTION_TIMEOUT);
    Pool pool = pool(ledger, stub, 2, false, SslMode.DISABLED);

    pool.query("DO 1").execute().await();
    SqlConnection connection = pool.getConnection().await();
    connection.query("DO 2").execute().await();
    connection.close().await();
    assertEquals(1, ledger.snapshot().open, ledger.snapshot()::toString);
    assertEquals(List.of("started 127.0.0.1:" + stub.port() + " #1"), listener.of("started"));
    assertEquals(1, listener.of("succeeded").size());

    pool.close().await();
    eventually(() -> ledger.snapshot().live == 0 && ledger.snapshot().clientsLive() == 0, ledger);
    eventually(() -> stub.open() == 0, ledger);
  }

  /**
   * E1, Codex's case with B = 1: member A accepts TCP and never greets; B is healthy. At E, A's client closes and its
   * permit is released; B connects, and a checkout within its deadline gets B. Live ≤ 1 throughout.
   */
  @Test
  void aSilentMemberCantHoldThePermitBeyondTheBound() {
    runStalledMember(StubServer.Behaviour.SILENT);
  }

  /** E2: as E1, with the greeting sent and the login never answered. */
  @Test
  void aMemberThatNeverAnswersTheLoginCantHoldThePermit() {
    runStalledMember(StubServer.Behaviour.MUTE_AFTER_GREETING);
  }

  private void runStalledMember(StubServer.Behaviour stall) {
    StubServer a = stub(stall);
    StubServer b = stub(StubServer.Behaviour.NORMAL);
    PhysicalLedger ledger = ledger(1, CONNECTION_TIMEOUT);
    Pool poolA = pool(ledger, a);
    Pool poolB = pool(ledger, b);

    long start = System.nanoTime();
    Future<SqlConnection> toA = poolA.getConnection();
    eventually(() -> a.accepted.get() == 1, ledger);
    Future<SqlConnection> toB = poolB.getConnection();
    eventually(() -> ledger.snapshot().deferred == 1, ledger);
    assertEquals(0, b.accepted.get(), "B must wait for the permit");

    SqlConnection connection = toB.toCompletionStage().toCompletableFuture().join();
    Duration took = Duration.ofNanos(System.nanoTime() - start);
    assertTrue(took.compareTo(CONNECTION_TIMEOUT) < 0, "B within its checkout deadline: " + took);
    assertTrue(took.compareTo(ESTABLISHMENT) >= 0, "B only after A's bound: " + took);
    eventually(toA::isComplete, ledger);
    assertTrue(toA.failed());
    assertInstanceOf(EstablishmentTimeoutException.class, toA.cause());
    eventually(() -> a.open() == 0, ledger);
    assertEquals(List.of("failed 127.0.0.1:" + a.port() + " #1 ESTABLISHMENT_TIMEOUT"), listener.of("failed"));
    assertEquals(1, ledger.snapshot().peakLive);
    assertEquals(1, ledger.snapshot().live);
    assertEquals(1, ledger.snapshot().clientsLive(), "only B's client");
    connection.close().await();
  }

  /** E3: PREFERRED, the TLS attempt fails and the plain one stalls: one bound over both; the second aborted by the close. */
  @Test
  void onePreferredBoundCoversBothAttempts() {
    StubServer a = stub(StubServer.Behaviour.SILENT, StubServer.Behaviour.CLOSE);
    PhysicalLedger ledger = ledger(1, CONNECTION_TIMEOUT);
    Pool pool = pool(ledger, a, 1, false, SslMode.PREFERRED);

    Future<SqlConnection> connect = pool.getConnection();
    eventually(() -> a.accepted.get() == 2, ledger);
    eventually(connect::isComplete, ledger);
    assertInstanceOf(EstablishmentTimeoutException.class, connect.cause());
    eventually(() -> a.open() == 0 && ledger.snapshot().live == 0, ledger);
    assertEquals(1, ledger.snapshot().releases);
    assertEquals(1, listener.of("failed").size());
    assertEquals(0, ledger.snapshot().clientsLive());
  }

  /** E14: PREFERRED with the first attempt stalled to the deadline: the fallback after the close is refused; one release. */
  @Test
  void aFallbackAtTheDeadlineIsRefused() {
    StubServer a = stub(StubServer.Behaviour.SILENT);
    PhysicalLedger ledger = ledger(1, CONNECTION_TIMEOUT);
    Pool pool = pool(ledger, a, 1, false, SslMode.PREFERRED);

    Future<SqlConnection> connect = pool.getConnection();
    eventually(connect::isComplete, ledger);
    assertInstanceOf(EstablishmentTimeoutException.class, connect.cause());
    eventually(() -> ledger.snapshot().live == 0, ledger);
    sleep(300);
    assertEquals(1, a.accepted.get(), "the fallback never reached the server");
    assertEquals(0, a.open());
    assertEquals(1, ledger.snapshot().releases);
  }

  /** E9: an establishment step that never ends (a connect handler that never hands back): closed at E, released. */
  @Test
  void aConnectionWhoseStepNeverEndsIsClosedAtTheBound() {
    StubServer a = stub(StubServer.Behaviour.NORMAL);
    PhysicalLedger ledger = ledger(1, CONNECTION_TIMEOUT);
    Pool pool = pool(ledger, a, 1, true, SslMode.DISABLED);

    SqlConnection connection = pool.getConnection().await();
    AtomicBoolean closed = new AtomicBoolean();
    connection.closeHandler(ignored -> closed.set(true));
    eventually(closed::get, ledger);
    eventually(() -> ledger.snapshot().live == 0 && a.open() == 0, ledger);
    assertEquals(List.of("failed 127.0.0.1:" + a.port() + " #1 ESTABLISHMENT_TIMEOUT"), listener.of("failed"));
    assertEquals(List.of("closed 127.0.0.1:" + a.port() + " #1 deliberate"), listener.of("closed"));
  }

  /**
   * E9 through Vert.x's own pending-connect path (finding 5): a real connect handler that never hands its connection
   * back. At E the socket is closed deliberately, Vert.x fails the pending connect, the checkout terminates, and a
   * healthy member gets the permit. B = 1.
   */
  @Test
  void aConnectHandlerThatNeverReturnsItsConnectionReleasesThePermit() {
    StubServer a = stub(StubServer.Behaviour.NORMAL);
    StubServer b = stub(StubServer.Behaviour.NORMAL);
    PhysicalLedger ledger = ledger(1, CONNECTION_TIMEOUT);
    AtomicBoolean handled = new AtomicBoolean();
    Pool poolA = pool(ledger, a, 1, true, SslMode.DISABLED, connection -> handled.set(true));
    Pool poolB = pool(ledger, b);

    long start = System.nanoTime();
    Future<SqlConnection> toA = poolA.getConnection();
    eventually(handled::get, ledger);
    Future<SqlConnection> toB = poolB.getConnection();
    eventually(() -> ledger.snapshot().deferred == 1, ledger);
    assertFalse(toA.isComplete(), "Vert.x waits for the handler");

    SqlConnection connection = toB.toCompletionStage().toCompletableFuture().join();
    Duration took = Duration.ofNanos(System.nanoTime() - start);
    assertTrue(took.compareTo(ESTABLISHMENT) >= 0 && took.compareTo(CONNECTION_TIMEOUT) < 0, "B at A's bound: " + took);
    eventually(toA::isComplete, ledger);
    Duration aTook = Duration.ofNanos(System.nanoTime() - start);
    assertTrue(toA.failed(), "A's checkout terminates");
    assertTrue(aTook.compareTo(CONNECTION_TIMEOUT.plusMillis(500)) < 0, "within its deadline: " + aTook);
    eventually(() -> a.open() == 0, ledger);
    assertEquals(List.of("failed 127.0.0.1:" + a.port() + " #1 ESTABLISHMENT_TIMEOUT"), listener.of("failed"));
    assertEquals(List.of("closed 127.0.0.1:" + a.port() + " #1 deliberate"), listener.of("closed"));
    assertEquals(1, ledger.snapshot().peakLive);
    System.out.println("E9 connect handler: A's checkout failed after " + aTook.toMillis() + " ms with "
        + toA.cause() + "; B connected after " + took.toMillis() + " ms");
    connection.close().await();
  }

  /** A step marked done in time keeps the connection past the bound. */
  @Test
  void aConnectionWhoseStepEndsInTimeStays() throws Exception {
    StubServer a = stub(StubServer.Behaviour.NORMAL);
    PhysicalLedger ledger = ledger(1, CONNECTION_TIMEOUT);
    Pool pool = pool(ledger, a, 1, true, SslMode.DISABLED);

    SqlConnection connection = pool.getConnection().await();
    Object physical = physical(connection);
    assertTrue(ledger.markHookDone(physical));
    sleep(ESTABLISHMENT.toMillis() + 300);
    connection.query("DO 1").execute().await();
    assertEquals(1, ledger.snapshot().open);
    connection.close().await();
  }

  /** B8: PhysicalConnections.close of a borrowed connection: released through its socket's close. */
  @Test
  void physicalConnectionsCloseReleasesThePermit() {
    StubServer a = stub(StubServer.Behaviour.NORMAL);
    PhysicalLedger ledger = ledger(1, CONNECTION_TIMEOUT);
    Pool pool = pool(ledger, a);

    SqlConnection connection = pool.getConnection().await();
    PhysicalConnections.close(connection).await();
    eventually(() -> ledger.snapshot().live == 0, ledger);
    assertEquals(1, listener.of("closed").size());
    // Stage 3 makes the router's closes deliberate (PhysicalLedger.closeDeliberately); until then, as the member's
    pool.query("DO 1").execute().await();
    assertEquals(2, a.accepted.get());
  }

  /**
   * E17: the caller's deadline ends before its deferred connect completes: the caller fails at its original deadline,
   * the connect continues under its own bound, and its late success joins the pool as idle.
   */
  @Test
  void aConnectOutlivingItsCheckoutJoinsThePool() {
    Duration timeout = Duration.ofMillis(1_500);
    StubServer a = stub(StubServer.Behaviour.NORMAL, StubServer.Behaviour.NORMAL, StubServer.Behaviour.SLOW);
    // Completes about 150 ms after the caller's deadline, well within its own bound
    a.slowMillis = 450;
    PhysicalLedger ledger = ledger(1, timeout);
    // Two pools sharing one budget, as the router's per-member pools do
    Pool other = pool(ledger, a, 1, false, SslMode.DISABLED);
    Pool pool = pool(ledger, a, 1, false, SslMode.DISABLED);

    SqlConnection held = other.getConnection().await();
    long start = System.nanoTime();
    Future<SqlConnection> waiting = pool.getConnection();
    eventually(() -> ledger.snapshot().deferred == 1, ledger);
    sleep(timeout.toMillis() - 300);
    PhysicalConnections.close(held).await();

    eventually(waiting::isComplete, ledger);
    Duration took = Duration.ofNanos(System.nanoTime() - start);
    assertTrue(waiting.failed(), "the caller's deadline isn't extended");
    assertTrue(took.compareTo(timeout.plusMillis(300)) < 0, "failed at its deadline: " + took);
    eventually(() -> ledger.snapshot().open == 1, ledger);
    assertEquals(2, a.accepted.get());
    assertEquals(2, listener.of("succeeded").size(), "the held one, and the late one");
    // It's idle in the pool: the next checkout takes it without connecting
    SqlConnection reused = pool.getConnection().await();
    assertEquals(2, a.accepted.get());
    reused.close().await();
  }

  /**
   * E13, Vert.x's part: a TCP connect completing after its client's close never leaves a socket open. Connect and close
   * at once, many times: every accepted connection closes, and every connect fails or its socket closes.
   */
  @Test
  void vertxClosesAConnectCompletingAfterItsClientsClose() {
    StubServer a = stub(StubServer.Behaviour.SILENT);
    int rounds = 200;
    List<Future<NetSocket>> connects = new ArrayList<>();
    for (int i = 0; i < rounds; i++) {
      NetClient client = vertx.createNetClient(new NetClientOptions().setConnectTimeout(1_000));
      connects.add(client.connect(a.port(), "127.0.0.1"));
      client.close();
    }
    eventually(() -> connects.stream().allMatch(Future::isComplete), null);
    eventually(() -> a.open() == 0, null);
    long succeeded = connects.stream().filter(Future::succeeded).count();
    for (Future<NetSocket> connect : connects) {
      if (connect.succeeded()) {
        // A close handler set now wouldn't run for a socket already closed: look at its channel
        io.netty.channel.Channel channel =
            ((io.vertx.core.internal.net.NetSocketInternal) connect.result()).channelHandlerContext().channel();
        eventually(() -> !channel.isOpen(), null);
      }
    }
    assertTrue(a.accepted.get() <= rounds);
    System.out.println("E13: " + rounds + " connect-then-close, " + succeeded + " connects succeeded, "
        + a.accepted.get() + " accepted, all closed");
  }

  private static Object physical(SqlConnection connection) {
    return ((io.vertx.sqlclient.internal.SqlConnectionInternal) connection).unwrap().unwrap();
  }

  private static void eventually(BooleanSupplier condition, PhysicalLedger ledger) {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > end) {
        throw new AssertionError("Timed out" + (ledger == null ? "" : ": " + ledger.snapshot()));
      }
      sleep(10);
    }
  }

  private static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }
}
