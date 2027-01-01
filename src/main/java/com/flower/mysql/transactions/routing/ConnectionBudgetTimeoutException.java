package com.flower.mysql.transactions.routing;

import java.time.Duration;

/**
 * A connect waited for a physical connection permit for longer than the pool's connection timeout, and wasn't
 * attempted: the pool's budget was in use. Local saturation, not a member failure.
 */
public final class ConnectionBudgetTimeoutException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public ConnectionBudgetTimeoutException(Endpoint endpoint, int budget, Duration waited) {
    super("No physical connection permit for " + endpoint + " within " + waited + ": all " + budget + " in use");
  }
}
