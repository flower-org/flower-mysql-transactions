package com.flower.mysql.transactions.routing;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.vertx.sqlclient.codec.SocketConnectionBase;
import io.vertx.sqlclient.spi.connection.Connection;
import javax.annotation.Nullable;

/** How a connection's physical socket is watched and closed. Tests replace it. */
interface PhysicalObserver {
  /** {@code connection}'s socket; null if this can't observe it, and it must then be refused. */
  @Nullable
  Socket observe(Connection connection);

  /** A physical socket. */
  interface Socket {
    /** Runs {@code action} once the socket has closed, at once if it has, whoever closed it. */
    void onClose(Runnable action);

    /** Starts closing the socket; {@link #onClose} tells when it has. */
    void close();
  }

  /**
   * Vert.x 5.2.5's: a MySQL connection is a {@link SocketConnectionBase} over a Netty channel, whose close future
   * completes once the socket has closed, whatever closed it.
   */
  PhysicalObserver VERTX =
      connection -> {
        if (!(connection instanceof SocketConnectionBase)) {
          return null;
        }
        Channel channel = ((SocketConnectionBase) connection).socket().channelHandlerContext().channel();
        return new Socket() {
          @Override
          public void onClose(Runnable action) {
            channel.closeFuture().addListener((ChannelFutureListener) ignored -> action.run());
          }

          @Override
          public void close() {
            // Its outcome is the close future's, which onClose watches
            var unused = channel.close();
          }
        };
      };
}
