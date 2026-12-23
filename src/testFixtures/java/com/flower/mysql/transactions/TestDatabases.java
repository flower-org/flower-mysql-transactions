package com.flower.mysql.transactions;

import io.vertx.mysqlclient.MySQLConnectOptions;
import java.util.concurrent.TimeUnit;

/**
 * The database tests' environment: {@code FLOWER_MYSQL_HOST}, unless set, skips them; {@code FLOWER_MYSQL_PORT},
 * {@code _DATABASE}, {@code _USER} and {@code _PASSWORD} default to 3306 and flower. A second Galera member, for the
 * tests across members, at {@code FLOWER_GALERA_HOST_2}, and {@code FLOWER_GALERA_PORT_2}, by default the first's.
 */
public final class TestDatabases {
  private TestDatabases() {}

  /** The options to connect to {@code host}, with the environment's port, database, user and password. */
  public static MySQLConnectOptions connectOptions(String host) {
    return new MySQLConnectOptions()
        .setHost(host)
        .setPort(Integer.parseInt(env("FLOWER_MYSQL_PORT", "3306")))
        .setDatabase(env("FLOWER_MYSQL_DATABASE", "flower"))
        .setUser(env("FLOWER_MYSQL_USER", "flower"))
        .setPassword(env("FLOWER_MYSQL_PASSWORD", "flower"))
        .setIdleTimeout(30)
        .setIdleTimeoutUnit(TimeUnit.SECONDS);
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
