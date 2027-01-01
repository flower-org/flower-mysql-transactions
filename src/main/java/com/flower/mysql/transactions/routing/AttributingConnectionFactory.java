package com.flower.mysql.transactions.routing;

import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.internal.ContextInternal;
import io.vertx.core.net.NetClientOptions;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.SslMode;
import io.vertx.sqlclient.spi.connection.Connection;
import io.vertx.sqlclient.spi.connection.ConnectionFactory;
import java.time.Duration;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import javax.annotation.Nullable;

/**
 * A pool's connection factory that makes each physical connection an accounted, bounded attempt of a {@link
 * PhysicalLedger}:
 *
 * <ol>
 *   <li>the connect takes a permit first, or waits for one without being attempted;
 *   <li>it gets a connection factory, and so a TCP client, of its own, whose connect timeout is clamped to {@link
 *       PhysicalLedger.Settings#connectTimeout}, and whose host is the endpoint's address in the {@link AddressBook}
 *       when it has one, so that no DNS lookup happens inside the attempt;
 *   <li>if it hasn't produced a connection ready for the pool within {@link PhysicalLedger.Settings#establishment},
 *       its client is closed: no channel of it stays open, nor can a new one open, the TLS fallback's included, and
 *       the pool is told it failed;
 *   <li>its permit is released once it can't become usable anymore: after its connect future has failed <b>and</b> its
 *       client has closed, or, for a connection, after its socket has closed <b>and</b> its client has closed. An
 *       expired timer never releases a permit itself.
 * </ol>
 *
 * A connection that arrives after its attempt's deadline is closed, never handed to the pool. Every outcome is told
 * to the ledger's {@link EstablishmentListener}, by endpoint.
 */
public final class AttributingConnectionFactory implements ConnectionFactory<MySQLConnectOptions> {
  private final PhysicalLedger ledger;
  private final AddressBook addresses;
  private final NetClientOptions transport;
  private final Function<NetClientOptions, ConnectionFactory<MySQLConnectOptions>> attempts;
  private final PhysicalObserver observer;
  private final boolean awaitStep;
  // Guarded by this
  private boolean closed;
  private final Set<Attempt> inFlight = new HashSet<>();

  /**
   * @param transport the pool's TCP options, copied for each attempt
   * @param attempts makes an attempt's own connection factory from its TCP options; closing it closes its client
   * @param awaitStep whether the establishment bound also covers a step after the connection reaches the pool, ended
   *     by {@link PhysicalLedger#markHookDone}; if not, it ends when the connection is handed to the pool
   */
  AttributingConnectionFactory(
      PhysicalLedger ledger,
      AddressBook addresses,
      NetClientOptions transport,
      Function<NetClientOptions, ConnectionFactory<MySQLConnectOptions>> attempts,
      PhysicalObserver observer,
      boolean awaitStep) {
    this.ledger = Objects.requireNonNull(ledger);
    this.addresses = Objects.requireNonNull(addresses);
    this.transport = new NetClientOptions(transport);
    this.attempts = Objects.requireNonNull(attempts);
    this.observer = Objects.requireNonNull(observer);
    this.awaitStep = awaitStep;
  }

  /** The TCP options of each attempt: the pool's, with the connect timeout clamped. */
  NetClientOptions attemptTransport() {
    NetClientOptions options = new NetClientOptions(transport);
    long clamp = ledger.settings().connectTimeout().toMillis();
    if (options.getConnectTimeout() <= 0 || options.getConnectTimeout() > clamp) {
      options.setConnectTimeout((int) Math.min(Integer.MAX_VALUE, clamp));
    }
    return options;
  }

  /**
   * The options of an attempt at {@code options}: connecting to the endpoint's address, unless it has none or TLS
   * must verify the host name, which then reaches the connect and is resolved inside the attempt.
   */
  MySQLConnectOptions attemptOptions(MySQLConnectOptions options) {
    if (options.isUsingDomainSocket() || options.getSslMode() == SslMode.VERIFY_IDENTITY) {
      return options;
    }
    String address = addresses.address(Endpoint.of(options));
    if (address == null || address.equals(options.getHost())) {
      return options;
    }
    return new MySQLConnectOptions(options).setHost(address);
  }

  @Override
  public Future<Connection> connect(Context context, MySQLConnectOptions options) {
    Endpoint endpoint = Endpoint.of(options);
    Promise<Connection> promise = ((ContextInternal) context).promise();
    synchronized (this) {
      if (closed) {
        return Future.failedFuture(new IllegalStateException("Connection factory closed"));
      }
    }
    ledger.request(
        endpoint,
        new PhysicalLedger.Grant() {
          @Override
          public void start(PhysicalLedger.Entry entry) {
            new Attempt(entry, context, options, promise).begin();
          }

          @Override
          public void expire() {
            promise.tryFail(
                new ConnectionBudgetTimeoutException(
                    endpoint, ledger.settings().budget(), ledger.settings().connectionTimeout()));
          }
        });
    return promise.future();
  }

  /** Refuses new connects, and aborts those in progress; open connections are the pool's to close. */
  @Override
  public Future<Void> close() {
    Set<Attempt> aborted;
    synchronized (this) {
      closed = true;
      aborted = new HashSet<>(inFlight);
    }
    for (Attempt attempt : aborted) {
      attempt.abort(new IllegalStateException("Connection factory closed"));
    }
    return Future.succeededFuture();
  }

  /**
   * One attempt, from its permit to its release. Its state moves forward only: connecting; then opened (a connection
   * exists and the ledger counts it open) or timed out or failed; ended (the future failed, or the socket closed) and
   * shut down (its client closed), in either order; then released.
   */
  private final class Attempt {
    private final PhysicalLedger.Entry entry;
    private final Context context;
    private final MySQLConnectOptions options;
    private final Promise<Connection> promise;
    private final Endpoint endpoint;
    // Guarded by this
    @Nullable private ConnectionFactory<MySQLConnectOptions> factory;
    @Nullable private RoutingClock.Timer deadline;
    /** A connection exists, and the ledger counts it open. */
    private boolean opened;
    /** The underlying connect has been called: its future will complete. */
    private boolean connectStarted;
    /** The establishment succeeded: the deadline doesn't apply anymore. */
    private boolean established;
    /** The establishment step failed: the connection is being closed, and can't be accepted anymore. */
    private boolean stepFailed;
    /** The connection's socket, once one exists: closed directly when the ledger can't close it. */
    @Nullable private PhysicalObserver.Socket socket;
    /** The deadline passed first, or the factory aborted it: the pool has been told it failed. */
    private boolean timedOut;
    /** The connect future has failed, or the connection's socket has closed. */
    private boolean ended;
    /** Its client is being created: a shutdown asked for meanwhile waits for it, and then closes it. */
    private boolean creating;
    private boolean shutdownStarted;
    private boolean shutdownDone;
    /** Its client's close failed: the permit stays held, as its channels may still be open. */
    private boolean shutdownFailed;
    private boolean released;
    /** The establishment bound, on the ledger's monotonic clock: checked at acceptance, whenever its timer runs. */
    private long deadlineNanos;

    Attempt(PhysicalLedger.Entry entry, Context context, MySQLConnectOptions options, Promise<Connection> promise) {
      this.entry = entry;
      this.context = context;
      this.options = options;
      this.promise = promise;
      this.endpoint = entry.endpoint();
    }

    void begin() {
      boolean refused;
      synchronized (AttributingConnectionFactory.this) {
        refused = closed;
        if (!refused) {
          inFlight.add(this);
        }
      }
      if (refused) {
        promise.tryFail(new IllegalStateException("Connection factory closed"));
        ledger.release(entry);
        return;
      }
      synchronized (this) {
        // The bound runs from the reservation, whatever happens before the connect starts
        deadlineNanos = entry.reservedNanos() + ledger.settings().establishment().toNanos();
      }
      ledger.listener().started(endpoint, entry.id());
      boolean abortedEarly;
      synchronized (this) {
        // The factory may have closed since this was registered: then no client is created at all
        abortedEarly = timedOut;
        if (abortedEarly) {
          ended = true;
        } else {
          creating = true;
        }
      }
      if (abortedEarly) {
        shutdown();
        return;
      }
      ConnectionFactory<MySQLConnectOptions> created;
      try {
        created = attempts.apply(attemptTransport());
      } catch (RuntimeException e) {
        synchronized (this) {
          creating = false;
        }
        fail(EstablishmentListener.Failure.SYNCHRONOUS_FAILURE, e);
        return;
      }
      ledger.clientCreated();
      boolean aborted;
      boolean pastBound = false;
      long remaining = 0;
      synchronized (this) {
        // One decision under one lock: publish the client, then abandon the attempt (aborted, or its bound passed)
        // or commit to connecting. Every abandonment records that it has ended: no connect future will come.
        factory = created;
        creating = false;
        aborted = timedOut;
        if (!aborted) {
          remaining = deadlineNanos - ledger.clock().nanoTime();
          pastBound = remaining <= 0;
          if (pastBound) {
            timedOut = true;
          }
        }
        if (aborted || pastBound) {
          ended = true;
        } else {
          // Before the timer exists: from now on, the connect's own future decides when the attempt has ended
          connectStarted = true;
        }
      }
      if (aborted) {
        shutdown();
        return;
      }
      if (pastBound) {
        // E.g. a slow client creation: the connect never starts
        ledger.listener().failed(endpoint, entry.id(), EstablishmentListener.Failure.ESTABLISHMENT_TIMEOUT, null);
        promise.tryFail(new EstablishmentTimeoutException(endpoint, ledger.settings().establishment(), null));
        shutdown();
        return;
      }
      Future<Connection> connecting;
      try {
        RoutingClock.Timer timer = ledger.clock().schedule(Duration.ofNanos(remaining), this::expired);
        synchronized (this) {
          deadline = timer;
        }
        connecting = created.connect(context, attemptOptions(options));
      } catch (RuntimeException e) {
        fail(EstablishmentListener.Failure.SYNCHRONOUS_FAILURE, e);
        return;
      }
      connecting.onComplete(
          ar -> {
            if (ar.succeeded()) {
              connected(ar.result());
            } else {
              fail(EstablishmentListener.Failure.CONNECT_FAILED, ar.cause());
            }
          });
    }

    /**
     * The establishment bound passed. Before a connection exists: tells the pool, and starts the client's shutdown.
     * After, when the bound also covers a step: closes the connection. Never releases the permit itself.
     */
    private void expired() {
      boolean wasOpened;
      synchronized (this) {
        if (timedOut || ended || established || stepFailed) {
          return;
        }
        timedOut = true;
        wasOpened = opened;
      }
      ledger.listener().failed(endpoint, entry.id(), EstablishmentListener.Failure.ESTABLISHMENT_TIMEOUT, null);
      if (wasOpened) {
        closeConnection();
      } else {
        promise.tryFail(new EstablishmentTimeoutException(endpoint, ledger.settings().establishment(), null));
        shutdown();
      }
    }

    /** Aborts it, if it has no connection yet: the factory is closing. */
    void abort(Throwable cause) {
      synchronized (this) {
        if (timedOut || ended || opened) {
          return;
        }
        timedOut = true;
        if (!connectStarted && !creating && factory == null) {
          // Before any client exists: no connect will start, and begin() creates none once it sees the abort
          ended = true;
        }
      }
      promise.tryFail(cause);
      shutdown();
    }

    /** The connect future failed, or threw. */
    private void fail(EstablishmentListener.Failure failure, Throwable cause) {
      boolean report;
      synchronized (this) {
        ended = true;
        report = !timedOut;
      }
      cancelDeadline();
      if (report) {
        ledger.listener().failed(endpoint, entry.id(), failure, cause);
        promise.tryFail(cause);
      }
      shutdown();
    }

    private void connected(Connection connection) {
      PhysicalObserver.Socket socket = observer.observe(connection);
      if (socket == null) {
        refuse(connection);
        return;
      }
      // Counted open before anything can close it; not idle until established
      boolean counted =
          ledger.opened(
              entry,
              connection,
              socket::close,
              new PhysicalLedger.Step() {
                @Override
                public boolean done() {
                  return stepDone();
                }

                @Override
                public void failed(Throwable cause) {
                  stepFailed(cause);
                }
              },
              false);
      synchronized (this) {
        this.socket = socket;
      }
      if (!counted) {
        // Its client's close had failed, which is terminal: refused and closed, the entry left as it is
        ledger.listener().failed(endpoint, entry.id(), EstablishmentListener.Failure.LATE_SUCCESS_REFUSED, null);
        promise.tryFail(new EstablishmentTimeoutException(endpoint, ledger.settings().establishment(), null));
        socket.close();
        return;
      }
      socket.onClose(this::socketClosed);
      boolean late;
      boolean gone;
      boolean reportTimeout = false;
      synchronized (this) {
        opened = true;
        gone = ended;
        if (!timedOut && !gone && pastDeadline()) {
          // Its timer hasn't run yet, but the bound has passed: as late as if it had
          timedOut = true;
          reportTimeout = true;
        }
        late = timedOut;
        if (!late && !gone && !awaitStep) {
          established = true;
        }
      }
      if (reportTimeout) {
        ledger.listener().failed(endpoint, entry.id(), EstablishmentListener.Failure.ESTABLISHMENT_TIMEOUT, null);
        promise.tryFail(new EstablishmentTimeoutException(endpoint, ledger.settings().establishment(), null));
      }
      if (gone && !late) {
        // Its socket had already closed: never hand a dead connection to the pool. The close was reported
        cancelDeadline();
        promise.tryFail(new IllegalStateException("Connection to " + endpoint + " closed during establishment"));
        return;
      }
      if (late) {
        ledger.listener().failed(endpoint, entry.id(), EstablishmentListener.Failure.LATE_SUCCESS_REFUSED, null);
        closeConnection();
        return;
      }
      if (!promise.tryComplete(connection)) {
        // The pool was answered meanwhile
        closeConnection();
        return;
      }
      ledger.listener().succeeded(endpoint, entry.id());
      if (!awaitStep) {
        ledger.markHookDone(connection);
      }
    }

    /**
     * The establishment step is done ({@link PhysicalLedger#markHookDone}): accepted if within the bound. If the bound
     * has passed, whether or not its timer has run, the connection is closed instead.
     */
    private boolean stepDone() {
      boolean expiredNow = false;
      synchronized (this) {
        if (established) {
          return true;
        }
        if (timedOut || ended || stepFailed) {
          return false;
        }
        if (pastDeadline()) {
          timedOut = true;
          expiredNow = true;
        } else {
          established = true;
        }
      }
      cancelDeadline();
      if (expiredNow) {
        ledger.listener().failed(endpoint, entry.id(), EstablishmentListener.Failure.ESTABLISHMENT_TIMEOUT, null);
        closeConnection();
        return false;
      }
      return true;
    }

    // Under this object's lock
    private boolean pastDeadline() {
      return ledger.clock().nanoTime() - deadlineNanos >= 0;
    }

    /** The establishment step failed: reported; the ledger closes the connection. */
    private void stepFailed(Throwable cause) {
      synchronized (this) {
        if (timedOut || established || stepFailed) {
          return;
        }
        stepFailed = true;
      }
      cancelDeadline();
      ledger.listener().failed(endpoint, entry.id(), EstablishmentListener.Failure.STEP_FAILED, cause);
    }

    /** A connection this can't observe can't be accounted: it's never pooled, and its client's shutdown closes it. */
    private void refuse(Connection connection) {
      boolean report;
      synchronized (this) {
        report = !timedOut;
        ended = true;
      }
      cancelDeadline();
      if (report) {
        ledger.listener().failed(endpoint, entry.id(), EstablishmentListener.Failure.UNEXPECTED_CONNECTION, null);
        promise.tryFail(new IllegalStateException("Unexpected connection " + connection.getClass().getName()));
      }
      shutdown();
    }

    private void socketClosed() {
      synchronized (this) {
        if (ended) {
          return;
        }
        ended = true;
      }
      cancelDeadline();
      ledger.listener().closed(endpoint, entry.id(), ledger.isDeliberate(entry));
      shutdown();
    }

    /** Closes the attempt's client, once; the permit is released when that's done and the attempt has ended. */
    private void shutdown() {
      ConnectionFactory<MySQLConnectOptions> closing;
      synchronized (this) {
        if (creating) {
          // begin() publishes the client next, sees the abort, and calls this again
          return;
        }
        if (shutdownStarted) {
          closing = null;
        } else {
          shutdownStarted = true;
          closing = factory;
          if (closing == null) {
            shutdownDone = true; // no client was ever created
          }
        }
      }
      if (closing == null) {
        maybeRelease();
        return;
      }
      Future<Void> done;
      try {
        done = closing.close();
      } catch (RuntimeException e) {
        done = Future.failedFuture(e);
      }
      done.onComplete(
          ar -> {
            if (ar.succeeded()) {
              shutdownDone();
            } else {
              shutdownFailed(ar.cause());
            }
          });
    }

    private void shutdownDone() {
      synchronized (this) {
        if (shutdownDone || shutdownFailed) {
          return;
        }
        shutdownDone = true;
      }
      ledger.clientClosed();
      maybeRelease();
    }

    /**
     * Its client's close failed, or threw: its channels may still be open, and nothing else can show they've closed,
     * so the permit stays held. Counted, so that it's visible; no retry.
     */
    private void shutdownFailed(Throwable cause) {
      synchronized (this) {
        if (shutdownDone || shutdownFailed) {
          return;
        }
        shutdownFailed = true;
      }
      ledger.clientCloseFailed(entry, cause);
    }

    private void maybeRelease() {
      synchronized (this) {
        if (!ended || !shutdownDone || released) {
          return;
        }
        released = true;
      }
      synchronized (AttributingConnectionFactory.this) {
        inFlight.remove(this);
      }
      ledger.release(entry);
    }

    /**
     * Closes the connection deliberately: through the ledger, which marks it deliberate, or directly if the ledger no
     * longer counts it open, e.g. its client's close failed meanwhile. Closing twice is harmless; never closing isn't.
     */
    private void closeConnection() {
      if (ledger.closeDeliberately(entry)) {
        return;
      }
      PhysicalObserver.Socket open;
      synchronized (this) {
        open = socket;
      }
      if (open != null) {
        open.close();
      }
    }

    private void cancelDeadline() {
      RoutingClock.Timer timer;
      synchronized (this) {
        timer = deadline;
      }
      if (timer != null) {
        timer.cancel();
      }
    }
  }
}
