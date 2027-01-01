package com.flower.mysql.transactions.routing;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nullable;

/**
 * What each endpoint's host resolves to, looked up outside any connection attempt, so that an attempt has no DNS
 * lookup in it: its establishment bound then covers all of it. An endpoint without an address is connected by its host
 * name, and its attempts resolve it themselves.
 */
public interface AddressBook {
  /** The address to connect to for {@code endpoint}, e.g. an IP literal; null to connect by its host. */
  @Nullable
  String address(Endpoint endpoint);

  /** No addresses: every attempt resolves its host itself. */
  AddressBook NONE = endpoint -> null;

  /** Addresses set by the caller, e.g. resolved when the pool is built and refreshed by its probes. */
  final class Fixed implements AddressBook {
    private final Map<Endpoint, String> addresses = new ConcurrentHashMap<>();

    public Fixed put(Endpoint endpoint, String address) {
      addresses.put(endpoint, address);
      return this;
    }

    public Fixed remove(Endpoint endpoint) {
      addresses.remove(endpoint);
      return this;
    }

    @Override
    @Nullable
    public String address(Endpoint endpoint) {
      return addresses.get(endpoint);
    }
  }
}
