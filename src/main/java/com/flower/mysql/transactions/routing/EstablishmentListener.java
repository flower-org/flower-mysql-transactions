package com.flower.mysql.transactions.routing;

import javax.annotation.Nullable;

/**
 * What happens to each physical connection attempt of a {@link PhysicalLedger}, by its endpoint: the attribution that
 * the member health registry builds on. Called outside every lock, on whatever thread the event happened; it must not
 * block. Each attempt has a number, unique within its ledger.
 */
public interface EstablishmentListener {
  /** A connect was let begin: it holds a permit from now. */
  default void started(Endpoint endpoint, long attempt) {}

  /** It connected, and was handed to its pool. */
  default void succeeded(Endpoint endpoint, long attempt) {}

  /** It ended without a usable connection. */
  default void failed(Endpoint endpoint, long attempt, Failure failure, @Nullable Throwable cause) {}

  /**
   * Its physical connection closed. {@code deliberate} if this package closed it (an establishment deadline, an
   * eviction, a failed establishment step), so it says nothing about the member.
   */
  default void closed(Endpoint endpoint, long attempt, boolean deliberate) {}

  /**
   * An attempt's own client failed to close: its channels may still be open, so its permit stays held. Not the
   * member's failure.
   */
  default void clientCloseFailed(Endpoint endpoint, long attempt, Throwable cause) {}

  /**
   * A connect waited for a permit longer than the pool's connection timeout, and was failed without being attempted:
   * local saturation, never the member's failure.
   */
  default void deferralExpired(Endpoint endpoint) {}

  /** How an attempt failed. */
  enum Failure {
    /** The connect, the MySQL startup or authentication failed: {@code cause} says how. */
    CONNECT_FAILED,
    /** {@code connect} threw instead of returning a future. */
    SYNCHRONOUS_FAILURE,
    /** It didn't complete within the establishment bound, so it was aborted. */
    ESTABLISHMENT_TIMEOUT,
    /** It completed after its establishment bound, and was refused. */
    LATE_SUCCESS_REFUSED,
    /** The connection wasn't of the shape this package can observe, and was refused. */
    UNEXPECTED_CONNECTION,
    /** An establishment step on the new connection failed, so it was closed. */
    STEP_FAILED
  }
}
