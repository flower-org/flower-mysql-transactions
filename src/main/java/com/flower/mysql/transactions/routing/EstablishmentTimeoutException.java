package com.flower.mysql.transactions.routing;

import java.time.Duration;
import javax.annotation.Nullable;

/** A physical connection attempt didn't complete within its establishment bound, and was aborted. */
public final class EstablishmentTimeoutException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  private final transient Endpoint endpoint;

  public EstablishmentTimeoutException(Endpoint endpoint, Duration bound, @Nullable Throwable cause) {
    super("Connecting to " + endpoint + " didn't complete within " + bound, cause);
    this.endpoint = endpoint;
  }

  public Endpoint endpoint() {
    return endpoint;
  }
}
