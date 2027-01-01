package com.flower.mysql.transactions.routing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.spi.connection.Connection;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The physical connection budget, B1–B9 and B11 of the design (§13), over scripted attempts. B10 is {@link
 * LedgerPropertyTest}.
 */
class PhysicalLedgerTest {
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

  /** B1: Codex's sequence, B = 1. B's connect is deferred until A's late connection is evicted, deliberately. */
  @Test
  void deferredConnectWaitsForTheEvictionOfALateConnection() {
    Rig rig = rig(1);
    Endpoint a = Rig.endpoint("a");
    Endpoint b = Rig.endpoint("b");

    // 1. Checkout to A: the factory reserves
    assertTrue(rig.ledger.tryStartCheckout(a));
    Future<Connection> first = rig.connect("a");
    assertEquals(1, rig.snapshot().reserved);
    rig.checkInvariant();
    // 2-3. The checkout times out: its state ends, the permit doesn't
    rig.ledger.checkoutEnded(a);
    assertEquals(1, rig.snapshot().live);
    // 4. Checkout to B: deferred, not attempted
    assertTrue(rig.ledger.tryStartCheckout(b));
    Future<Connection> second = rig.connect("b");
    assertEquals(1, rig.snapshot().deferred);
    assertEquals(1, rig.clients.size(), "B's connect must not start");
    rig.checkInvariant();
    // 5. A connects: idle, A has no checkout in progress, so it's evicted; 6. B reserves
    Connection late = rig.pending("a").succeed();
    assertTrue(first.succeeded());
    assertTrue(rig.socket(late).closed, "A's idle connection is evicted");
    assertEquals(List.of("closed a:3306 #1 deliberate"), rig.listener.of("closed"));
    assertEquals(0, rig.snapshot().deferred);
    assertEquals(1, rig.snapshot().reserved);
    rig.checkInvariant();
    rig.pending("b").succeed();
    assertTrue(second.succeeded());
    assertEquals(1, rig.snapshot().peakLive);
    assertEquals(1, rig.snapshot().evictions);
  }

  /** B2: as B1, but A's late connect fails: its permit is released at the failure, and B proceeds. */
  @Test
  void aFailedLateConnectReleasesItsPermit() {
    Rig rig = rig(1);
    assertTrue(rig.ledger.tryStartCheckout(Rig.endpoint("a")));
    Future<Connection> first = rig.connect("a");
    rig.ledger.checkoutEnded(Rig.endpoint("a"));
    Future<Connection> second = rig.connect("b");
    assertEquals(1, rig.snapshot().deferred);

    rig.pending("a").fail("refused");
    assertTrue(first.failed());
    assertEquals(1, rig.snapshot().releases);
    assertEquals(0, rig.snapshot().deferred);
    rig.checkInvariant();
    rig.pending("b").succeed();
    assertTrue(second.succeeded());
    assertEquals(1, rig.snapshot().peakLive);
  }

  /** B3: a deferred connect older than the connection timeout is failed, not attempted, as local saturation. */
  @Test
  void aDeferredConnectExpiresAfterTheConnectionTimeout() {
    Rig rig = rig(1);
    Connection held = connectAndBorrow(rig, "a");
    Future<Connection> deferred = rig.connect("b");

    rig.clock.advance(Rig.CONNECTION_TIMEOUT.minusMillis(1));
    assertFalse(deferred.isComplete());
    rig.clock.advance(Duration.ofMillis(1));
    assertTrue(deferred.failed());
    assertInstanceOf(ConnectionBudgetTimeoutException.class, deferred.cause());
    assertEquals(List.of("deferral-expired b:3306"), rig.listener.of("deferral-expired"));
    assertEquals(1, rig.clients.size(), "never attempted");
    assertEquals(1, rig.snapshot().live);
    rig.checkInvariant();
    // A permit freed later starts nothing
    rig.socket(held).closeNow();
    assertEquals(0, rig.snapshot().live);
    assertEquals(1, rig.clients.size());
  }

  /** B4: a late success while A's delegate has a waiter goes to that waiter; no eviction while a checkout is in progress. */
  @Test
  void noEvictionFromADelegateWithACheckoutInProgress() {
    Rig rig = rig(1);
    Endpoint a = Rig.endpoint("a");
    assertTrue(rig.ledger.tryStartCheckout(a));
    Future<Connection> first = rig.connect("a");
    Future<Connection> second = rig.connect("b");

    Connection connection = rig.pending("a").succeed();
    assertTrue(first.succeeded());
    assertFalse(rig.socket(connection).closed, "A's checkout could be handed this one");
    assertEquals(0, rig.snapshot().idle);
    assertEquals(0, rig.snapshot().evictions);
    // Handed to the waiter, which ends its checkout: borrowed, still not evictable
    assertTrue(rig.ledger.borrowed(connection));
    rig.ledger.checkoutEnded(a);
    assertFalse(rig.socket(connection).closed);
    assertFalse(second.isComplete());
    // Returned: idle now, so evicted for B
    rig.ledger.returned(connection);
    assertTrue(rig.socket(connection).closed);
    rig.pending("b").succeed();
    assertTrue(second.succeeded());
    rig.checkInvariant();
  }

  /** The router must start no checkout on a member while one of its connections is being evicted. */
  @Test
  void evictingIsVisibleUntilTheSocketCloses() {
    Rig rig = rig(1);
    Connection connection = connectAndReturn(rig, "a");
    rig.socket(connection).holdClose = true;
    rig.connect("b");
    assertTrue(rig.ledger.evicting(Rig.endpoint("a")));
    assertFalse(rig.ledger.evicting(Rig.endpoint("b")));
    assertFalse(rig.ledger.tryStartCheckout(Rig.endpoint("a")), "no checkout admitted while evicting");
    assertEquals(0, rig.ledger.checkoutsInProgress(Rig.endpoint("a")));
    rig.socket(connection).closeNow();
    assertFalse(rig.ledger.evicting(Rig.endpoint("a")));
    assertTrue(rig.ledger.tryStartCheckout(Rig.endpoint("a")));
  }

  /** B5: an eviction racing Vert.x's own idle eviction of the same socket: one close, one release. */
  @Test
  void evictionRacingAnotherCloseReleasesOnce() {
    Rig rig = rig(1);
    Connection connection = connectAndReturn(rig, "a");
    Rig.Socket socket = rig.socket(connection);
    socket.holdClose = true;

    rig.connect("b");
    assertEquals(1, socket.closeRequests, "evicted");
    socket.close(); // Vert.x's idle eviction, meanwhile
    socket.closeNow();
    socket.closeNow();
    assertEquals(2, socket.closeRequests);
    assertEquals(1, rig.listener.of("closed").size());
    assertEquals(1, rig.snapshot().releases);
    assertEquals(1, rig.snapshot().reserved, "b's connect started once");
    rig.checkInvariant();
  }

  /** B6: the socket closed before its close listener was added: released once, at once, never handed over. */
  @Test
  void anAlreadyClosedSocketIsReleasedAtOnce() {
    Rig rig = rig(1);
    Future<Connection> connect = rig.connect("a");
    Connection connection = rig.connection();
    rig.socket(connection).closeNow();

    rig.pending("a").succeed(connection);
    assertTrue(connect.failed(), "a dead connection is never handed to the pool");
    assertEquals(List.of("closed a:3306 #1 unexpected"), rig.listener.of("closed"));
    assertEquals(0, rig.snapshot().live);
    assertEquals(1, rig.snapshot().releases);
    assertTrue(rig.last().shutdownDone);
    rig.checkInvariant();
  }

  /** B7: a borrowed connection's socket closed by the server: released, the borrow cleared, reported unexpected. */
  @Test
  void aBorrowedConnectionClosedByTheServerIsReleased() {
    Rig rig = rig(2);
    Connection connection = connectAndBorrow(rig, "a");
    assertEquals(1, rig.snapshot().borrowed);

    rig.socket(connection).closeNow();
    assertEquals(0, rig.snapshot().borrowed);
    assertEquals(0, rig.snapshot().live);
    assertEquals(List.of("closed a:3306 #1 unexpected"), rig.listener.of("closed"));
    assertFalse(rig.ledger.borrowed(connection), "no longer the ledger's");
    rig.checkInvariant();
  }

  /** B8: a connection the router closes on purpose (e.g. a drain) is released, and reported deliberate. */
  @Test
  void aDeliberateCloseOfABorrowedConnectionIsNotTheMembers() {
    Rig rig = rig(2);
    Connection connection = connectAndBorrow(rig, "a");

    assertTrue(rig.ledger.closeDeliberately(connection));
    assertEquals(List.of("closed a:3306 #1 deliberate"), rig.listener.of("closed"));
    assertEquals(0, rig.snapshot().live);
    assertFalse(rig.ledger.closeDeliberately(connection), "already released");
  }

  /** B9: every member excluded in turn, with borrowed, idle, reserved and deferred entries: within budget throughout. */
  @Test
  void successiveExclusionsStayWithinTheBudget() {
    Rig rig = rig(4);
    Connection a1 = connectAndBorrow(rig, "a");
    Connection b1 = connectAndReturn(rig, "b");
    rig.connect("c");
    rig.connect("c");
    assertEquals(4, rig.snapshot().live);
    rig.connect("a"); // deferred: evicts b's idle connection, then starts
    assertTrue(rig.socket(b1).closed);
    rig.connect("b"); // deferred: nothing idle to evict
    assertEquals(1, rig.snapshot().deferred);
    rig.checkInvariant();

    for (String host : List.of("a", "b", "c")) {
      rig.ledger.evictIdle(Rig.endpoint(host));
      rig.checkInvariant();
      assertTrue(rig.snapshot().borrowed <= rig.snapshot().budget);
    }
    // a's borrowed connection is evicted once returned, as its member is excluded
    rig.ledger.returned(a1);
    assertTrue(rig.socket(a1).closed);
    rig.checkInvariant();
    // c's attempts fail; a's deferred-then-started one too
    for (Rig.Client client : rig.clients) {
      if (client.connecting()) {
        client.fail("excluded member");
        rig.checkInvariant();
      }
    }
    while (rig.clients.stream().anyMatch(Rig.Client::connecting)) {
      rig.clients.stream().filter(Rig.Client::connecting).findFirst().get().fail("excluded member");
      rig.checkInvariant();
    }
    assertEquals(0, rig.snapshot().live);
    assertEquals(0, rig.snapshot().deferred);
    assertEquals(4, rig.snapshot().peakLive);
    rig.checkAtRest();
  }

  /** An excluded member's connections that become idle later are evicted then; retained again once it recovers. */
  @Test
  void anExcludedMembersIdleConnectionsAreEvictedUntilRetained() {
    Rig rig = rig(3);
    Endpoint a = Rig.endpoint("a");
    Connection borrowed = connectAndBorrow(rig, "a");
    rig.ledger.evictIdle(a);
    assertFalse(rig.socket(borrowed).closed);
    rig.ledger.returned(borrowed);
    assertTrue(rig.socket(borrowed).closed);

    rig.ledger.retainIdle(a);
    Connection kept = connectAndReturn(rig, "a");
    assertFalse(rig.socket(kept).closed);
    assertEquals(1, rig.snapshot().idle);
  }

  /** B11: a connection of a shape the factory can't observe is refused, closed with its client, and reported. */
  @Test
  void aConnectionOfUnexpectedShapeIsRefused() {
    Rig rig = rig(1);
    Future<Connection> connect = rig.connect("a");
    rig.pending("a").succeed(Rig.fakeConnection());

    assertTrue(connect.failed());
    assertEquals(List.of("failed a:3306 #1 UNEXPECTED_CONNECTION"), rig.listener.of("failed"));
    assertTrue(rig.last().shutdownDone, "its client, and so its channel, closed");
    assertEquals(0, rig.snapshot().live);
    rig.checkAtRest();
  }

  /** Without reported borrows, nothing is ever evicted: a deferred connect waits for a close or expires. */
  @Test
  void withoutBorrowReportsNothingIsEvicted() {
    Rig rig = new Rig(vertx.getOrCreateContext(), 1, false, false, AddressBook.NONE);
    Future<Connection> first = rig.connect("a");
    Connection open = rig.pending("a").succeed();
    assertTrue(first.succeeded());
    Future<Connection> deferred = rig.connect("b");
    assertFalse(rig.socket(open).closed);
    assertThrows(IllegalStateException.class, () -> rig.ledger.evictIdle(Rig.endpoint("a")));
    rig.clock.advance(Rig.CONNECTION_TIMEOUT);
    assertTrue(deferred.failed());
  }

  @Test
  void settingsAreValidated() {
    Duration e = Rig.ESTABLISHMENT;
    Duration ct = Rig.CONNECT_TIMEOUT;
    Duration t = Rig.CONNECTION_TIMEOUT;
    assertThrows(IllegalArgumentException.class, () -> new PhysicalLedger.Settings(0, e, ct, t, true));
    assertThrows(IllegalArgumentException.class, () -> new PhysicalLedger.Settings(1, t, ct, t, true));
    assertThrows(IllegalArgumentException.class, () -> new PhysicalLedger.Settings(1, e, e.plusMillis(1), t, true));
    assertThrows(IllegalArgumentException.class, () -> new PhysicalLedger.Settings(1, e, Duration.ZERO, t, true));
  }

  @Test
  void checkoutEndsMustMatchStarts() {
    Rig rig = rig(1);
    assertThrows(IllegalStateException.class, () -> rig.ledger.checkoutEnded(Rig.endpoint("a")));
  }

  /** A connection of {@code host}, handed out and borrowed through the router. */
  static Connection connectAndBorrow(Rig rig, String host) {
    Endpoint endpoint = Rig.endpoint(host);
    assertTrue(rig.ledger.tryStartCheckout(endpoint));
    Future<Connection> connect = rig.connect(host);
    Connection connection = rig.pending(host).succeed();
    assertTrue(connect.succeeded());
    assertTrue(rig.ledger.borrowed(connection));
    rig.ledger.checkoutEnded(endpoint);
    return connection;
  }

  /** A connection of {@code host}, borrowed and returned: idle. */
  static Connection connectAndReturn(Rig rig, String host) {
    Connection connection = connectAndBorrow(rig, host);
    rig.ledger.returned(connection);
    return connection;
  }
}
