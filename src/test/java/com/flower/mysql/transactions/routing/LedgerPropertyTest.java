package com.flower.mysql.transactions.routing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.spi.connection.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * B10 and E10 of the design (§13): random interleavings of checkouts, borrows, returns, connect outcomes, establishment
 * stalls and steps, late successes, held shutdowns, server closes, deliberate closes, exclusions and the passing of
 * time. After every event: live within the budget, and no client or socket the ledger doesn't count. At the end, once
 * every borrow is returned and every stall resolved: every permit released exactly once, nothing deferred, and a
 * healthy member's connect proceeds.
 */
class LedgerPropertyTest {
  private static final int SEEDS = 300;
  private static final int EVENTS = 400;
  private static Vertx vertx;

  @BeforeAll
  static void start() {
    vertx = Vertx.vertx();
  }

  @AfterAll
  static void stop() {
    vertx.close().await();
  }

  @Test
  void theBudgetHoldsUnderRandomInterleavings() {
    for (int seed = 0; seed < SEEDS; seed++) {
      try {
        run(seed);
      } catch (AssertionError e) {
        throw new AssertionError("seed " + seed + ": " + e.getMessage(), e);
      }
    }
  }

  private void run(long seed) {
    Random random = new Random(seed);
    int budget = 1 + random.nextInt(3);
    boolean awaitStep = random.nextBoolean();
    Rig rig = new Rig(vertx.getOrCreateContext(), budget, true, awaitStep, AddressBook.NONE);
    List<String> hosts = List.of("a", "b", "c");
    Map<String, Integer> checkouts = new HashMap<>();
    List<Connection> handed = new ArrayList<>();
    List<Connection> borrowed = new ArrayList<>();
    List<Future<Connection>> connects = new ArrayList<>();

    for (int event = 0; event < EVENTS; event++) {
      String host = hosts.get(random.nextInt(hosts.size()));
      Endpoint endpoint = Rig.endpoint(host);
      switch (random.nextInt(14)) {
        case 0:
        case 1:
          connects.add(rig.connect(host));
          break;
        case 2:
          // Refused while one of its connections is being evicted, as the router's admission would be
          if (rig.ledger.tryStartCheckout(endpoint)) {
            checkouts.merge(host, 1, Integer::sum);
          }
          break;
        case 3:
          if (checkouts.getOrDefault(host, 0) > 0) {
            rig.ledger.checkoutEnded(endpoint);
            checkouts.merge(host, -1, Integer::sum);
          }
          break;
        case 4:
          connecting(rig, random).ifPresent(c -> handed.add(c.succeed()));
          break;
        case 5:
          connecting(rig, random).ifPresent(c -> c.fail("refused"));
          break;
        case 6:
          rig.clock.advance(Duration.ofMillis(random.nextInt(4_000)));
          break;
        case 7:
          pick(random, handed).ifPresent(c -> {
            if (rig.ledger.borrowed(c)) {
              borrowed.add(c);
            }
          });
          break;
        case 8:
          pick(random, borrowed).ifPresent(c -> {
            borrowed.remove(c);
            rig.ledger.returned(c);
          });
          break;
        case 9:
          pick(random, handed).ifPresent(c -> rig.socket(c).closeNow());
          break;
        case 10:
          pick(random, handed).ifPresent(c -> {
            if (random.nextBoolean()) {
              rig.ledger.markHookDone(c);
            } else {
              rig.ledger.stepFailed(c, new RuntimeException("step"));
            }
          });
          break;
        case 11:
          if (random.nextBoolean()) {
            rig.ledger.evictIdle(endpoint);
          } else {
            rig.ledger.retainIdle(endpoint);
          }
          break;
        case 12:
          // The next attempts' clients: their shutdown held, or their close not failing the connect (late successes)
          rig.shutdownAtOnce = random.nextBoolean();
          rig.closeFailsConnect = random.nextBoolean();
          rig.clients.stream().filter(c -> c.shutdownStarted && !c.shutdownDone).findAny()
              .ifPresent(Rig.Client::finishShutdown);
          break;
        default:
          pick(random, handed).ifPresent(rig.ledger::closeDeliberately);
          break;
      }
      rig.checkInvariant();
    }

    // Every borrow returned, every checkout ended, every stall resolved: no deadlock, and all released
    borrowed.forEach(rig.ledger::returned);
    checkouts.forEach((host, n) -> {
      for (int i = 0; i < n; i++) {
        rig.ledger.checkoutEnded(Rig.endpoint(host));
      }
    });
    rig.shutdownAtOnce = true;
    rig.closeFailsConnect = true;
    for (int round = 0; round < 10; round++) {
      rig.clients.stream().filter(c -> c.shutdownStarted && !c.shutdownDone).forEach(Rig.Client::finishShutdown);
      // A closed client's connect fails, as Vert.x's does, whatever this run scripted
      rig.clients.stream().filter(c -> c.shutdownStarted && c.connecting()).forEach(c -> c.fail("client closed"));
      rig.clock.advance(Rig.CONNECTION_TIMEOUT);
      rig.sockets.values().forEach(Rig.Socket::closeNow);
      rig.checkInvariant();
    }
    PhysicalLedger.Snapshot end = rig.snapshot();
    assertEquals(0, end.live, end::toString);
    assertEquals(0, end.deferred, end::toString);
    assertEquals(end.attempts, end.releases, end::toString);
    assertEquals(0, end.clientsLive(), end::toString);
    assertTrue(end.peakLive <= budget);
    assertTrue(connects.stream().allMatch(Future::isComplete), "every connect answered");

    // A healthy member's connect proceeds once a permit is free
    rig.ledger.retainIdle(Rig.endpoint("a"));
    Future<Connection> healthy = rig.connect("a");
    rig.pending("a").succeed();
    assertTrue(healthy.succeeded());
  }

  private static java.util.Optional<Rig.Client> connecting(Rig rig, Random random) {
    List<Rig.Client> connecting = rig.clients.stream().filter(Rig.Client::connecting).collect(Collectors.toList());
    return pick(random, connecting);
  }

  private static <T> java.util.Optional<T> pick(Random random, List<T> items) {
    return items.isEmpty() ? java.util.Optional.empty() : java.util.Optional.of(items.get(random.nextInt(items.size())));
  }
}
