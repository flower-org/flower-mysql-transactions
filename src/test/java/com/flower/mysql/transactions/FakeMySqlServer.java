package com.flower.mysql.transactions;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetSocket;
import java.util.function.BiConsumer;

/** A server that speaks enough of the MySQL protocol to accept any login, and leaves the commands to the test. */
final class FakeMySqlServer {
  private FakeMySqlServer() {}

  /** Listens on a free local port; {@code answer} gets each command's payload, and must answer it. */
  static Future<NetServer> listen(Vertx vertx, BiConsumer<NetSocket, Buffer> answer) {
    return vertx.createNetServer().connectHandler(socket -> serve(socket, answer)).listen(0, "127.0.0.1");
  }

  private static void serve(NetSocket socket, BiConsumer<NetSocket, Buffer> answer) {
    Buffer received = Buffer.buffer();
    boolean[] loggedIn = {false};
    int[] consumed = {0};
    socket.handler(
        data -> {
          received.appendBuffer(data);
          while (received.length() >= consumed[0] + 4
              && received.length() >= consumed[0] + 4 + received.getMediumLE(consumed[0])) {
            int start = consumed[0] + 4;
            consumed[0] = start + received.getMediumLE(consumed[0]);
            if (!loggedIn[0]) {
              loggedIn[0] = true;
              ok(socket, 2);
            } else {
              answer.accept(socket, received.getBuffer(start, consumed[0]));
            }
          }
        });
    Buffer greeting = Buffer.buffer().appendByte((byte) 10).appendString("8.0.0\0").appendIntLE(1);
    greeting.appendString("abcdefgh\0").appendUnsignedShortLE(0xA209).appendByte((byte) 33).appendUnsignedShortLE(2);
    greeting.appendUnsignedShortLE(0x0008).appendByte((byte) 21).appendBytes(new byte[10]);
    send(socket, 0, greeting.appendString("abcdefghijkl\0mysql_native_password\0"));
  }

  static void ok(NetSocket socket, int sequence) {
    send(socket, sequence, Buffer.buffer().appendBytes(new byte[] {0, 0, 0, 2, 0, 0, 0}));
  }

  static void error(NetSocket socket, int code, String message) {
    Buffer error = Buffer.buffer().appendByte((byte) 0xFF).appendUnsignedShortLE(code);
    send(socket, 1, error.appendString("#HY000" + message));
  }

  static void send(NetSocket socket, int sequence, Buffer payload) {
    socket.write(Buffer.buffer().appendMediumLE(payload.length()).appendByte((byte) sequence).appendBuffer(payload));
  }
}
