package com.flower.mysql.transactions.routing;

import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetSocket;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * An in-process TCP server that speaks just enough of the MySQL protocol, each accepted connection behaving as the
 * test scripted: answering normally, closing at once, never greeting, greeting and then never answering the login, or
 * greeting late. No database.
 */
final class StubServer {
  enum Behaviour {
    /** Greets, accepts any login, answers every command with an OK. */
    NORMAL,
    /** Closes the connection as soon as it's accepted. */
    CLOSE,
    /** Accepts TCP and never sends the greeting. */
    SILENT,
    /** Greets, and never answers the login. */
    MUTE_AFTER_GREETING,
    /** As NORMAL, with the greeting {@link #slowMillis} late. */
    SLOW
  }

  private final Vertx vertx;
  private final ConcurrentLinkedQueue<Behaviour> script = new ConcurrentLinkedQueue<>();
  private final Behaviour otherwise;
  final AtomicInteger accepted = new AtomicInteger();
  final AtomicInteger closed = new AtomicInteger();
  final List<NetSocket> sockets = new CopyOnWriteArrayList<>();
  volatile long slowMillis = 500;
  private NetServer server;

  private StubServer(Vertx vertx, Behaviour otherwise, Behaviour... first) {
    this.vertx = vertx;
    this.otherwise = otherwise;
    script.addAll(List.of(first));
  }

  /** A server on a free local port: the connections behave as {@code first}, in order, then as {@code otherwise}. */
  static StubServer start(Vertx vertx, Behaviour otherwise, Behaviour... first) {
    StubServer stub = new StubServer(vertx, otherwise, first);
    stub.server = vertx.createNetServer().connectHandler(stub::accept).listen(0, "127.0.0.1").await();
    return stub;
  }

  int port() {
    return server.actualPort();
  }

  void stop() {
    server.close().await();
  }

  /** Accepted connections not yet closed. */
  int open() {
    return accepted.get() - closed.get();
  }

  private void accept(NetSocket socket) {
    accepted.incrementAndGet();
    sockets.add(socket);
    socket.closeHandler(ignored -> closed.incrementAndGet());
    Behaviour behaviour = script.poll();
    if (behaviour == null) {
      behaviour = otherwise;
    }
    switch (behaviour) {
      case CLOSE:
        socket.close();
        break;
      case SILENT:
        socket.handler(ignored -> {});
        break;
      case MUTE_AFTER_GREETING:
        socket.handler(ignored -> {});
        greet(socket);
        break;
      case SLOW:
        serve(socket);
        vertx.setTimer(slowMillis, ignored -> greet(socket));
        break;
      default:
        serve(socket);
        greet(socket);
        break;
    }
  }

  private static void serve(NetSocket socket) {
    Buffer received = Buffer.buffer();
    int[] consumed = {0};
    boolean[] loggedIn = {false};
    socket.handler(
        data -> {
          received.appendBuffer(data);
          while (received.length() >= consumed[0] + 4
              && received.length() >= consumed[0] + 4 + received.getMediumLE(consumed[0])) {
            int start = consumed[0] + 4;
            int sequence = received.getUnsignedByte(consumed[0] + 3);
            consumed[0] = start + received.getMediumLE(consumed[0]);
            int command = received.getUnsignedByte(start);
            if (!loggedIn[0]) {
              loggedIn[0] = true;
              ok(socket, sequence + 1);
            } else if (command == 0x01) {
              socket.close(); // COM_QUIT
            } else {
              ok(socket, 1);
            }
          }
        });
  }

  private static void greet(NetSocket socket) {
    Buffer greeting = Buffer.buffer().appendByte((byte) 10).appendString("8.0.0\0").appendIntLE(1);
    greeting.appendString("abcdefgh\0").appendUnsignedShortLE(0xA209).appendByte((byte) 33).appendUnsignedShortLE(2);
    greeting.appendUnsignedShortLE(0x0008).appendByte((byte) 21).appendBytes(new byte[10]);
    send(socket, 0, greeting.appendString("abcdefghijkl\0mysql_native_password\0"));
  }

  private static void ok(NetSocket socket, int sequence) {
    send(socket, sequence, Buffer.buffer().appendBytes(new byte[] {0, 0, 0, 0x02, 0, 0, 0}));
  }

  private static void send(NetSocket socket, int sequence, Buffer payload) {
    socket.write(Buffer.buffer().appendMediumLE(payload.length()).appendByte((byte) sequence).appendBuffer(payload));
  }
}
