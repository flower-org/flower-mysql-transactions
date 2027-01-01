package com.flower.mysql.transactions.routing;

import io.vertx.sqlclient.SqlConnectOptions;
import java.util.Objects;

/**
 * A database member as configured: its host and port, never credentials. Two endpoints are the same if both are; what
 * a host resolves to is kept elsewhere ({@link AddressBook}).
 */
public final class Endpoint {
  private final String host;
  private final int port;

  public Endpoint(String host, int port) {
    this.host = Objects.requireNonNull(host, "host");
    if (host.isBlank()) {
      throw new IllegalArgumentException("An endpoint needs a host");
    }
    if (port < 1 || port > 65535) {
      throw new IllegalArgumentException("Port out of range: " + port);
    }
    this.port = port;
  }

  /** The endpoint {@code options} connect to. */
  public static Endpoint of(SqlConnectOptions options) {
    return new Endpoint(options.getHost(), options.getPort());
  }

  public String host() {
    return host;
  }

  public int port() {
    return port;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof Endpoint)) {
      return false;
    }
    Endpoint other = (Endpoint) o;
    return port == other.port && host.equals(other.host);
  }

  @Override
  public int hashCode() {
    return 31 * host.hashCode() + port;
  }

  /** {@code host:port}, an IPv6 address in brackets. */
  @Override
  public String toString() {
    return (host.indexOf(':') >= 0 ? "[" + host + "]" : host) + ":" + port;
  }
}
