package com.flower.mysql.transactions.routing;

import java.time.Duration;

/**
 * A checkout's single deadline: its connection timeout, from the original request. Moving the checkout to another
 * member never extends it; a move is started only if enough of it is left for a connect.
 */
public final class CheckoutDeadline {
  private final RoutingClock clock;
  private final long endNanos;

  private CheckoutDeadline(RoutingClock clock, long endNanos) {
    this.clock = clock;
    this.endNanos = endNanos;
  }

  /** The deadline of a checkout requested now, with {@code timeout} to complete. */
  public static CheckoutDeadline start(RoutingClock clock, Duration timeout) {
    return new CheckoutDeadline(clock, clock.nanoTime() + timeout.toNanos());
  }

  /** What's left; zero once it has passed. */
  public Duration remaining() {
    return Duration.ofNanos(Math.max(0, endNanos - clock.nanoTime()));
  }

  public boolean passed() {
    return endNanos - clock.nanoTime() <= 0;
  }

  /**
   * Whether a move to another member may start: at least {@code connectTimeout}, the attempts' clamped connect
   * timeout, is left. Otherwise the checkout should fail now, as a local timeout.
   */
  public boolean allowsMove(Duration connectTimeout) {
    return endNanos - clock.nanoTime() >= connectTimeout.toNanos();
  }
}
