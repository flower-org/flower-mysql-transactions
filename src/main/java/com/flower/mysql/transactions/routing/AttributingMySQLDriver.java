package com.flower.mysql.transactions.routing;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.internal.VertxInternal;
import io.vertx.core.net.NetClientOptions;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.impl.MySQLConnectionFactory;
import io.vertx.mysqlclient.spi.MySQLDriver;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.internal.PoolInternal;
import io.vertx.sqlclient.spi.connection.ConnectionFactory;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Vert.x's MySQL driver, whose pools connect through an {@link AttributingConnectionFactory}: every physical
 * connection is a bounded, accounted attempt of one {@link PhysicalLedger}. Opt-in: a pool uses it only if built with
 * {@code ClientBuilder.pool(driver)}; pools built otherwise are unchanged. Everything else is the MySQL driver's.
 *
 * <p>A pool built with it must fit its ledger: its {@code maxSize} at most the budget, and its connection timeout the
 * ledger's, so that the establishment bound is shorter than it. Several pools, one per member, may share one ledger,
 * and so one budget.
 */
public final class AttributingMySQLDriver extends MySQLDriver {
  private final PhysicalLedger ledger;
  private final AddressBook addresses;
  private final PhysicalObserver observer;
  private final boolean awaitStep;

  /**
   * @param awaitStep whether the establishment bound also covers a step after a connection reaches its pool, ended by
   *     {@link PhysicalLedger#markHookDone}
   */
  public AttributingMySQLDriver(PhysicalLedger ledger, AddressBook addresses, boolean awaitStep) {
    this(ledger, addresses, PhysicalObserver.VERTX, awaitStep);
  }

  AttributingMySQLDriver(
      PhysicalLedger ledger, AddressBook addresses, PhysicalObserver observer, boolean awaitStep) {
    this.ledger = Objects.requireNonNull(ledger);
    this.addresses = Objects.requireNonNull(addresses);
    this.observer = Objects.requireNonNull(observer);
    this.awaitStep = awaitStep;
  }

  public PhysicalLedger ledger() {
    return ledger;
  }

  @Override
  public ConnectionFactory<MySQLConnectOptions> createConnectionFactory(
      Vertx vertx, NetClientOptions transportOptions) {
    VertxInternal internal = (VertxInternal) vertx;
    return new AttributingConnectionFactory(
        ledger,
        addresses,
        transportOptions,
        options -> new MySQLConnectionFactory(internal, options),
        observer,
        awaitStep);
  }

  @Override
  protected PoolInternal newPool(
      VertxInternal vertx,
      Handler<SqlConnection> connectHandler,
      Supplier<Future<MySQLConnectOptions>> databases,
      PoolOptions poolOptions,
      NetClientOptions transportOptions) {
    check(poolOptions, ledger.settings());
    return super.newPool(vertx, connectHandler, databases, poolOptions, transportOptions);
  }

  /** Refuses a pool that doesn't fit {@code settings}. */
  static void check(PoolOptions poolOptions, PhysicalLedger.Settings settings) {
    if (poolOptions.getMaxSize() > settings.budget()) {
      throw new IllegalArgumentException(
          "The pool's maxSize (" + poolOptions.getMaxSize() + ") exceeds the ledger's budget (" + settings.budget()
              + ")");
    }
    TimeUnit unit = poolOptions.getConnectionTimeoutUnit();
    Duration timeout = Duration.ofNanos(unit.toNanos(poolOptions.getConnectionTimeout()));
    if (!timeout.equals(settings.connectionTimeout())) {
      throw new IllegalArgumentException(
          "The pool's connection timeout (" + timeout + ") isn't the ledger's (" + settings.connectionTimeout()
              + ")");
    }
  }
}
