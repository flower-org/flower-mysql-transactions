package com.flower.mysql.transactions.routing;

import io.vertx.core.Vertx;
import java.time.Duration;

/** Time for the routing classes: a monotonic clock and one-shot timers. Tests replace it with a manual one. */
public interface RoutingClock {
  /** A monotonic reading, in nanoseconds, as {@link System#nanoTime()}. */
  long nanoTime();

  /** Runs {@code task} once, after {@code delay}, unless cancelled first. */
  Timer schedule(Duration delay, Runnable task);

  /** A scheduled task. */
  interface Timer {
    /** Whether it was cancelled before it ran. */
    boolean cancel();
  }

  /** The system's monotonic clock, with {@code vertx}'s timers. */
  static RoutingClock of(Vertx vertx) {
    return new RoutingClock() {
      @Override
      public long nanoTime() {
        return System.nanoTime();
      }

      @Override
      public Timer schedule(Duration delay, Runnable task) {
        long id = vertx.setTimer(Math.max(1, delay.toMillis()), ignored -> task.run());
        return () -> vertx.cancelTimer(id);
      }
    };
  }
}
