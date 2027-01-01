package com.flower.mysql.transactions.routing;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** A clock that moves only when told; due timers run on the caller's thread, in due order. */
final class ManualClock implements RoutingClock {
  private long now = 1_000_000_000L;
  private long sequence;
  private final List<Scheduled> timers = new ArrayList<>();

  private static final class Scheduled {
    final long due;
    final long order;
    final Runnable task;
    boolean cancelled;

    Scheduled(long due, long order, Runnable task) {
      this.due = due;
      this.order = order;
      this.task = task;
    }
  }

  @Override
  public synchronized long nanoTime() {
    return now;
  }

  @Override
  public synchronized Timer schedule(Duration delay, Runnable task) {
    Scheduled scheduled = new Scheduled(now + delay.toNanos(), sequence++, task);
    timers.add(scheduled);
    return () -> {
      synchronized (ManualClock.this) {
        boolean pending = !scheduled.cancelled && timers.remove(scheduled);
        scheduled.cancelled = true;
        return pending;
      }
    };
  }

  /** Moves the clock forward by {@code delta}, running each timer due meanwhile, at its time. */
  void advance(Duration delta) {
    long end;
    synchronized (this) {
      end = now + delta.toNanos();
    }
    while (true) {
      Scheduled next;
      synchronized (this) {
        next =
            timers.stream()
                .filter(t -> t.due <= end)
                .min(Comparator.<Scheduled>comparingLong(t -> t.due).thenComparingLong(t -> t.order))
                .orElse(null);
        if (next == null) {
          now = end;
          return;
        }
        timers.remove(next);
        now = Math.max(now, next.due);
      }
      next.task.run();
    }
  }

  /** Moves the clock forward by {@code delta} without running any timer: timers delivered late. */
  synchronized void advanceWithoutTimers(Duration delta) {
    now += delta.toNanos();
  }

  /** Runs the timers already due, late. */
  void runDue() {
    advance(Duration.ZERO);
  }

  synchronized int pending() {
    return timers.size();
  }
}
