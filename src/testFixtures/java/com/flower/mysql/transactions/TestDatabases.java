package com.flower.mysql.transactions;

import io.vertx.core.net.NetClientOptions;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.ClientBuilder;
import io.vertx.sqlclient.Pool;
import java.util.concurrent.TimeUnit;

/**
 * The database tests' environment: {@code FLOWER_MYSQL_HOST}, unless set, skips them; {@code FLOWER_MYSQL_PORT},
 * {@code _DATABASE}, {@code _USER} and {@code _PASSWORD} default to 3306 and flower. A second Galera member, for the
 * tests across members, at {@code FLOWER_GALERA_HOST_2}, and {@code FLOWER_GALERA_PORT_2}, by default the first's.
 */
public final class TestDatabases {
  private TestDatabases() {}

  /**
   * {@code options}, with the driver's prepared statement cache on, as recommended to applications; off if {@code
   * FLOWER_IT_CACHE_STATEMENTS} is {@code 0}. For every module's integration tests, so they can run either way.
   * {@link #connectOptions} leaves the cache off, the driver's default: the benchmarks set it themselves.
   */
  public static MySQLConnectOptions cachingStatements(MySQLConnectOptions options) {
    String setting = env("FLOWER_IT_CACHE_STATEMENTS", "1");
    if (!setting.equals("0") && !setting.equals("1")) {
      throw new IllegalArgumentException("FLOWER_IT_CACHE_STATEMENTS must be 0 or 1, not " + setting);
    }
    return options.setCachePreparedStatements(setting.equals("1"));
  }

  /** The options to connect to {@code host}, with the environment's port, database, user and password. */
  public static MySQLConnectOptions connectOptions(String host) {
    return new MySQLConnectOptions()
        .setHost(host)
        .setPort(Integer.parseInt(env("FLOWER_MYSQL_PORT", "3306")))
        .setDatabase(env("FLOWER_MYSQL_DATABASE", "flower"))
        .setUser(env("FLOWER_MYSQL_USER", "flower"))
        .setPassword(env("FLOWER_MYSQL_PASSWORD", "flower"));
  }

  /** The builder of a pool whose connections have the tests' idle timeout, 30 s. */
  public static ClientBuilder<Pool> pool() {
    return MySQLBuilder.pool().with(new NetClientOptions().setIdleTimeout(30).setIdleTimeoutUnit(TimeUnit.SECONDS));
  }

  /** The variable {@code name}, or {@code fallback} if it isn't set. */
  public static String env(String name, String fallback) {
    String value = System.getenv(name);
    return value == null ? fallback : value;
  }

  /** The options to connect through {@code proxy} to the database of {@code direct}. */
  public static MySQLConnectOptions proxied(MySQLConnectOptions direct, FaultProxy proxy) {
    return new MySQLConnectOptions(direct).setHost("127.0.0.1").setPort(proxy.port());
  }
}
