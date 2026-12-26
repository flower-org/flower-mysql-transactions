package com.flower.mysql.transactions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetSocket;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLConnection;
import io.vertx.sqlclient.Tuple;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The driver in use sends a cached statement's parameter types again after the server rejected the execute that carried
 * them, as Galera does with a conflict. Released Vert.x versions up to 5.2.5 don't: the retry fails, or stores a wrong
 * value. This fails if the build uses one of them rather than the vertx-sql-client submodule, or a release with the fix.
 */
class DriverParameterTypesTest {
  /** For each execute, whether it carried the parameter types. */
  private final List<Boolean> typesSent = new CopyOnWriteArrayList<>();

  @Test
  void theTypesAreSentAgainAfterARejectedExecute() throws Exception {
    Vertx vertx = Vertx.vertx();
    try {
      NetServer server = await(FakeMySqlServer.listen(vertx, this::answer));
      MySQLConnection connection =
          await(
              MySQLConnection.connect(
                  vertx,
                  new MySQLConnectOptions()
                      .setHost("127.0.0.1")
                      .setPort(server.actualPort())
                      .setUser("user")
                      .setPassword("")
                      .setCachePreparedStatements(true)));
      await(update(connection, 7L));
      assertThrows(ExecutionException.class, () -> await(update(connection, 2.5)), "rejected");
      await(update(connection, 2.5));
      await(update(connection, 2.5));
      assertEquals(List.of(true, true, true, false), typesSent);
    } finally {
      await(vertx.close());
    }
  }

  private static Future<?> update(MySQLConnection connection, Object value) {
    return connection.preparedQuery("UPDATE t SET a = ?").execute(Tuple.of(value));
  }

  /** Accepts any statement, but rejects the second execute. */
  private void answer(NetSocket socket, Buffer command) {
    switch (command.getByte(0)) {
      case 0x16: // prepare: statement 1, no columns, one parameter
        FakeMySqlServer.send(socket, 1, Buffer.buffer().appendBytes(new byte[] {0, 1, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0}));
        Buffer parameter = Buffer.buffer().appendByte((byte) 3).appendString("def").appendBytes(new byte[3]);
        parameter.appendByte((byte) 1).appendString("?").appendByte((byte) 0).appendByte((byte) 12);
        parameter.appendUnsignedShortLE(63).appendIntLE(0).appendByte((byte) 0xFD).appendBytes(new byte[5]);
        FakeMySqlServer.send(socket, 2, parameter);
        FakeMySqlServer.send(socket, 3, Buffer.buffer().appendBytes(new byte[] {(byte) 0xFE, 0, 0, 2, 0}));
        break;
      case 0x17: // execute: the flag follows the statement id, flags, iterations, and null bitmap
        typesSent.add(command.getByte(11) == 1);
        if (typesSent.size() == 2) {
          FakeMySqlServer.error(socket, 1213, "Deadlock found when trying to get lock");
        } else {
          FakeMySqlServer.ok(socket, 1);
        }
        break;
      case 0x01: // quit
        socket.close();
        break;
      default:
        FakeMySqlServer.ok(socket, 1);
    }
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }
}
