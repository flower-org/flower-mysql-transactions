package com.flower.mysql.transactions;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.codec.SocketConnectionBase;
import io.vertx.sqlclient.internal.SqlConnectionInternal;
import io.vertx.sqlclient.spi.connection.Connection;

/**
 * Closes the database connection underneath a pooled {@link SqlConnection}, so the pool can't reuse it (EPH-22).
 * {@link GuardedTransactions} discards a connection it can't clean up so; Ephemra closes a hook's that outlasts its
 * timeout.
 *
 * <p>The only code here that uses Vert.x internals: Vert.x has no public API to
 * discard one pooled connection, as {@link SqlConnection#close()} returns it to the pool. Written against Vert.x
 * 5.2.5: a pooled connection unwraps to the pool's {@code PooledConnection}, which unwraps to the physical {@link
 * SocketConnectionBase}. Its {@code close} rejects every command sent after it, so neither a late hook statement
 * nor a {@code COMMIT} can reach the server, and quits once the statement in flight, if any, completes. The server
 * then rolls the transaction back: a client that quits or disconnects never commits. The socket closes, and the
 * pool removes the connection.
 *
 * <p>Ending the session with {@code KILL CONNECTION} isn't an alternative: on Galera (MariaDB 11.4.5, Galera 4.23), a
 * session that kills itself commits its open transaction. A {@code KILL} from another connection must reach the same
 * member, which a proxy or load balancer doesn't guarantee. So if the connection can't be closed here, nothing else
 * is tried: the caller keeps it out of the pool until it closes otherwise, e.g. by the idle timeout.
 *
 * <p>Don't give the connection back with {@link SqlConnection#close()} after: the pool could hand it out, closed,
 * before it removes it. Closing an already closed connection completes at once.
 *
 * <p>Any Vert.x upgrade must re-run {@code GuardedTransactionsIT}'s cleanup tests, and {@code MySqlEphemraStoreIT}'s
 * timeout tests, on MariaDB and on Galera.
 */
public final class PhysicalConnections {
  private PhysicalConnections() {}

  /**
   * Starts closing {@code connection}'s physical connection, also a guarded transaction's body's; its {@code
   * closeHandler} runs once it's closed. The
   * future completes then too, or fails if it couldn't be closed.
   *
   * @throws IllegalStateException if {@code connection} isn't a pooled connection over a physical one, as in Vert.x
   *     5.2.5; nothing was closed
   */
  public static Future<Void> close(SqlConnection connection) {
    if (connection instanceof GuardedConnection) {
      // A guarded transaction's body's: the connection underneath
      connection = ((GuardedConnection) connection).connection();
    }
    if (!(connection instanceof SqlConnectionInternal)) {
      throw unsupported("connection", connection);
    }
    Connection pooled = ((SqlConnectionInternal) connection).unwrap();
    Connection physical = pooled.unwrap();
    if (physical == pooled || !(physical instanceof SocketConnectionBase)) {
      throw unsupported("physical connection", physical);
    }
    Promise<Void> closed = Promise.promise();
    // The holder is only for a pooled connection, to check who releases it
    physical.close(null, closed);
    return closed.future();
  }

  private static IllegalStateException unsupported(String what, Object found) {
    return new IllegalStateException(
        "can't close the physical connection: unexpected " + what + " " + found.getClass().getName()
            + "; written against Vert.x 5.2.5's internals");
  }
}
