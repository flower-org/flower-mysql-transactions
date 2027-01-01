package com.flower.mysql.transactions.routing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.net.NetClientOptions;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.spi.connection.Connection;
import io.vertx.sqlclient.spi.connection.ConnectionFactory;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;
import javax.annotation.Nullable;

/**
 * A ledger and factory over scripted attempts: each attempt's client, connect and shutdown complete only when the test
 * says, so every interleaving is deterministic. Nothing opens a socket.
 */
final class Rig {
  static final Duration ESTABLISHMENT = Duration.ofSeconds(5);
  static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(2);
  static final Duration CONNECTION_TIMEOUT = Duration.ofSeconds(10);

  final ManualClock clock = new ManualClock();
  final RecordingListener listener = new RecordingListener();
  final PhysicalLedger ledger;
  final List<Client> clients = new CopyOnWriteArrayList<>();
  final IdentityHashMap<Connection, Socket> sockets = new IdentityHashMap<>();
  final AttributingConnectionFactory factory;
  private final Context context;
  /** Whether closing a client fails its connect in progress, as Vert.x's does; a test turns it off for races. */
  boolean closeFailsConnect = true;
  /** Whether a client's shutdown completes at once; otherwise {@link Client#finishShutdown}. */
  boolean shutdownAtOnce = true;
  /** Runs just before each attempt's client is created, on the creating thread: for races. */
  volatile Runnable beforeClientCreation = () -> {};
  /** How the next clients' close ends. */
  volatile CloseOutcome closeOutcome = CloseOutcome.SUCCEEDS;

  enum CloseOutcome {
    SUCCEEDS,
    FAILS,
    THROWS
  }

  /** A connect that throws instead of returning a future, once. */
  @Nullable RuntimeException throwOnConnect;

  Rig(Context context, int budget, boolean evictIdle, boolean awaitStep, AddressBook addresses) {
    this.context = context;
    this.ledger =
        new PhysicalLedger(
            new PhysicalLedger.Settings(budget, ESTABLISHMENT, CONNECT_TIMEOUT, CONNECTION_TIMEOUT, evictIdle),
            clock,
            listener);
    this.factory =
        new AttributingConnectionFactory(
            ledger,
            addresses,
            new NetClientOptions().setConnectTimeout(60_000),
            this::newClient,
            connection -> sockets.get(connection),
            awaitStep);
  }

  Rig(Context context, int budget) {
    this(context, budget, true, false, AddressBook.NONE);
  }

  private ConnectionFactory<MySQLConnectOptions> newClient(NetClientOptions transport) {
    beforeClientCreation.run();
    Client client = new Client(transport);
    clients.add(client);
    return client;
  }

  static MySQLConnectOptions options(String host) {
    return new MySQLConnectOptions().setHost(host).setPort(3306).setUser("u").setPassword("");
  }

  static Endpoint endpoint(String host) {
    return new Endpoint(host, 3306);
  }

  /** What Vert.x's pool does for a new connection to {@code host}. */
  Future<Connection> connect(String host) {
    return factory.connect(context, options(host));
  }

  /** The last client created, i.e. the attempt started last. */
  Client last() {
    return clients.get(clients.size() - 1);
  }

  /** The client of the attempt connecting to {@code host} that started last and hasn't completed its connect. */
  Client pending(String host) {
    for (int i = clients.size() - 1; i >= 0; i--) {
      Client client = clients.get(i);
      if (client.host().equals(host) && client.connecting()) {
        return client;
      }
    }
    throw new AssertionError("No connect in progress to " + host);
  }

  /** A connection of the shape the factory can observe, with its socket. */
  Connection connection() {
    Connection connection = fakeConnection();
    sockets.put(connection, new Socket());
    return connection;
  }

  /** A connection of a shape the factory can't observe. */
  static Connection fakeConnection() {
    return (Connection)
        Proxy.newProxyInstance(
            Rig.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (proxy, method, args) -> {
              switch (method.getName()) {
                case "hashCode":
                  return System.identityHashCode(proxy);
                case "equals":
                  return proxy == args[0];
                case "toString":
                  return "fake connection";
                default:
                  throw new UnsupportedOperationException(method.getName());
              }
            });
  }

  Socket socket(Connection connection) {
    Socket socket = sockets.get(connection);
    if (socket == null) {
      throw new AssertionError("Not a rig connection");
    }
    return socket;
  }

  PhysicalLedger.Snapshot snapshot() {
    return ledger.snapshot();
  }

  /**
   * The invariants at any instant: live within the budget, and no resource the ledger doesn't count: every client not
   * yet shut down, and every socket not yet closed, belongs to a live entry.
   */
  void checkInvariant() {
    PhysicalLedger.Snapshot s = snapshot();
    assertTrue(s.live <= s.budget, () -> "over budget: " + s);
    assertEquals(s.live, s.reserved + s.open + s.closeFailed, () -> "live isn't reserved + open + close failed: " + s);
    assertTrue(s.reserved >= 0, () -> "negative reserved: " + s);
    long unclosedClients = clients.stream().filter(c -> !c.shutdownDone).count();
    assertTrue(unclosedClients <= s.live, () -> unclosedClients + " clients not shut down, " + s);
    long openSockets = sockets.values().stream().filter(k -> k.handedOut && !k.closed).count();
    assertTrue(openSockets <= s.live, () -> openSockets + " sockets open, " + s);
    assertTrue(s.releases <= s.attempts, () -> "more releases than attempts: " + s);
  }

  /** At rest: nothing connecting, shutting down or closing, so clients live is exactly reserved + open. */
  void checkAtRest() {
    PhysicalLedger.Snapshot s = snapshot();
    assertEquals(
        s.reserved + s.open + s.closeFailed, s.clientsLive(), () -> "clients live isn't live entries: " + s);
    assertEquals(s.clientsCreated, clients.size(), () -> "clients created: " + s);
  }

  /** A scripted attempt client: an underlying connection factory with its own TCP client. */
  final class Client implements ConnectionFactory<MySQLConnectOptions> {
    final NetClientOptions transport;
    final CloseOutcome closeOutcome = Rig.this.closeOutcome;
    final List<MySQLConnectOptions> connects = new ArrayList<>();
    @Nullable Promise<Connection> connect;
    @Nullable Promise<Void> shutdown;
    boolean shutdownStarted;
    boolean shutdownDone;

    Client(NetClientOptions transport) {
      this.transport = transport;
    }

    String host() {
      return connects.isEmpty() ? "" : connects.get(0).getHost();
    }

    boolean connecting() {
      Promise<Connection> p = connect;
      return p != null && !p.future().isComplete();
    }

    @Override
    public Future<Connection> connect(Context context, MySQLConnectOptions options) {
      RuntimeException toThrow = throwOnConnect;
      if (toThrow != null) {
        throwOnConnect = null;
        throw toThrow;
      }
      connects.add(options);
      if (shutdownStarted) {
        // A closed client refuses new connects, as Vert.x's does
        return Future.failedFuture(new IllegalStateException("Client is closed"));
      }
      connect = Promise.promise();
      return connect.future();
    }

    /** The connect succeeds with a new observable connection, which it returns. */
    Connection succeed() {
      Connection connection = connection();
      succeed(connection);
      return connection;
    }

    void succeed(Connection connection) {
      Socket socket = sockets.get(connection);
      if (socket != null) {
        socket.handedOut = true;
      }
      requireConnect().complete(connection);
    }

    void fail(String why) {
      requireConnect().fail(new RuntimeException(why));
    }

    private Promise<Connection> requireConnect() {
      Promise<Connection> p = connect;
      if (p == null) {
        throw new AssertionError("No connect");
      }
      return p;
    }

    @Override
    public Future<Void> close() {
      if (shutdownStarted) {
        throw new AssertionError("A client was closed twice");
      }
      shutdownStarted = true;
      if (closeOutcome == CloseOutcome.THROWS) {
        throw new IllegalStateException("close threw");
      }
      if (closeOutcome == CloseOutcome.FAILS) {
        return Future.failedFuture(new IllegalStateException("close failed"));
      }
      Promise<Connection> p = connect;
      if (closeFailsConnect && p != null) {
        p.tryFail(new IllegalStateException("Client closed"));
      }
      shutdown = Promise.promise();
      if (shutdownAtOnce) {
        finishShutdown();
      }
      return shutdown.future();
    }

    /** The shutdown started earlier fails: its channels' state is unknown. */
    void failShutdown() {
      Promise<Void> p = shutdown;
      if (p == null) {
        throw new AssertionError("No shutdown started");
      }
      p.tryFail(new IllegalStateException("close failed"));
    }

    void finishShutdown() {
      Promise<Void> p = shutdown;
      if (p == null) {
        throw new AssertionError("No shutdown started");
      }
      shutdownDone = true;
      p.tryComplete();
    }
  }

  /** A connection's socket: closed by anyone, once; each close action runs once. */
  static final class Socket implements PhysicalObserver.Socket {
    private final List<Runnable> onClose = new ArrayList<>();
    boolean closed;
    boolean handedOut;
    int closeRequests;
    /** Holds a requested close until {@link #closeNow}, e.g. for a close racing another. */
    boolean holdClose;
    /** Runs when the factory starts watching this socket: after the ledger counted it, before it's disposed of. */
    Runnable onWatch = () -> {};

    @Override
    public void onClose(Runnable action) {
      onWatch.run();
      if (closed) {
        action.run();
      } else {
        onClose.add(action);
      }
    }

    @Override
    public void close() {
      closeRequests++;
      if (!holdClose) {
        closeNow();
      }
    }

    /** The socket closes, e.g. the server closed it. */
    void closeNow() {
      if (closed) {
        return;
      }
      closed = true;
      List<Runnable> actions = new ArrayList<>(onClose);
      onClose.clear();
      actions.forEach(Runnable::run);
    }
  }

  /** Fails the test unless {@code condition} holds. */
  static void require(boolean condition, Supplier<String> message) {
    assertTrue(condition, message);
  }
}
