/**
 * Copyright (c) 2026 YCSB Contributors. All rights reserved.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License"); you
 * may not use this file except in compliance with the License. You
 * may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
 * implied. See the License for the specific language governing
 * permissions and limitations under the License. See accompanying
 * LICENSE file.
 */
package site.ycsb.db;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.flush.FlushConsolidationHandler;
import io.netty.handler.ssl.SslContext;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timer;
import io.tarantool.core.IProtoClient;
import io.tarantool.core.IProtoClientImpl;
import io.tarantool.core.connection.ConnectionFactory;
import io.tarantool.core.protocol.IProtoResponse;
import io.tarantool.core.protocol.requests.IProtoAuth.AuthType;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.LongSupplier;

/**
 * Connections to one or several Tarantool instances. They are thread-safe and shared by all YCSB threads.
 */
class TarantoolConnections implements AutoCloseable {
  private static final long CONNECT_TIMEOUT_MS = 3000;

  private final List<IProtoClient> clients = new ArrayList<>();
  private final Health[] health;
  private final EventLoopGroup eventLoopGroup;
  private final Timer timer = new HashedWheelTimer();

  /**
   * Opens the connections.
   *
   * @param addresses instances to connect to.
   * @param perAddress number of connections to every instance.
   * @param sslContext SSL settings, or null to connect without encryption.
   */
  TarantoolConnections(List<InetSocketAddress> addresses, int perAddress, SslContext sslContext)
      throws Exception {
    Map<InetSocketAddress, Health> byAddress = new HashMap<>();
    health = new Health[addresses.size()];
    for (int i = 0; i < addresses.size(); i++) {
      health[i] = byAddress.computeIfAbsent(addresses.get(i), key -> new Health());
    }
    int total = addresses.size() * perAddress;
    eventLoopGroup = new MultiThreadIoEventLoopGroup(
        Math.min(total, Runtime.getRuntime().availableProcessors()), NioIoHandler.newFactory());
    ConnectionFactory factory = new ConnectionFactory(new Bootstrap()
        .group(eventLoopGroup)
        .channel(NioSocketChannel.class)
        .option(ChannelOption.TCP_NODELAY, true), sslContext, timer);
    try {
      for (int i = 0; i < total; i++) {
        // Requests of concurrent YCSB threads are sent with one system call when possible.
        FlushConsolidationHandler flushConsolidation = new FlushConsolidationHandler(
            FlushConsolidationHandler.DEFAULT_EXPLICIT_FLUSH_AFTER_FLUSHES, true);
        IProtoClient client = new IProtoClientImpl(
            factory, timer, IProtoClientImpl.DEFAULT_WATCHER_OPTS, null, flushConsolidation, false);
        clients.add(client);
        // Neighbours in the list belong to different instances, so taking them in turn balances the load.
        client.connect(addresses.get(i % addresses.size()), CONNECT_TIMEOUT_MS).join();
      }
    } catch (RuntimeException exc) {
      close();
      throw exc;
    }
  }

  /** Authenticates all the connections. Without it they work as guest. */
  void authorize(String user, String password, AuthType authType) {
    for (IProtoClient client : clients) {
      client.authorize(user, password, authType).join();
    }
  }

  int addressCount() {
    return health.length;
  }

  /** A check of one router must never succeed on another router. */
  Balancer validationBalancer(int address) {
    return new Balancer(clients, health, address, true, System::nanoTime);
  }

  /** Creates a balancer. Every YCSB thread needs its own one. */
  Balancer balancer(int start) {
    return new Balancer(clients, health, start, false, System::nanoTime);
  }

  @Override
  public void close() throws Exception {
    try {
      for (IProtoClient client : clients) {
        client.close();
      }
    } finally {
      // No quiet period: YCSB includes the cleanup in the overall run time.
      eventLoopGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS).awaitUninterruptibly();
      timer.stop();
    }
  }

  /** Shared by every connection and thread using the same address. */
  static final class Health {
    private static final long COOLDOWN = TimeUnit.SECONDS.toNanos(5);
    private static final int TIMEOUT_LIMIT = 2;

    private int timeouts;
    private long retryAt;
    private boolean probing;
    private int generation;

    private long delay(LongSupplier clock) {
      if (timeouts < TIMEOUT_LIMIT) {
        return 0;
      }
      if (probing) {
        return TimeUnit.MILLISECONDS.toNanos(50);
      }
      long remaining = retryAt - clock.getAsLong();
      if (remaining <= 0) {
        probing = true;
      }
      return remaining;
    }

    private synchronized void finish(int requestGeneration, boolean timeout, LongSupplier clock) {
      // Requests still in flight when the cooldown began must not change its outcome.
      if (requestGeneration != generation) {
        return;
      }
      probing = false;
      if (!timeout) {
        timeouts = 0;
      } else if (++timeouts >= TIMEOUT_LIMIT) {
        generation++;
        retryAt = clock.getAsLong() + COOLDOWN;
      }
    }
  }

  /** Takes the connections in turn and skips lost or unresponsive ones. Isn't thread-safe. */
  static final class Balancer {
    private final List<IProtoClient> clients;
    private final Health[] health;
    private final int step;
    private final LongSupplier clock;
    private int position;

    Balancer(List<IProtoClient> clients, Health[] health, int start, boolean pinned, LongSupplier clock) {
      this.clients = clients;
      this.health = health;
      this.clock = clock;
      step = pinned ? health.length : 1;
      position = start % clients.size();
    }

    IProtoResponse execute(Function<IProtoClient, CompletableFuture<IProtoResponse>> request) {
      // Leave time for the recovery request if every address is cooling down.
      long budget = 2 * Health.COOLDOWN;
      while (true) {
        long wait = Long.MAX_VALUE;
        for (int i = 0; i < clients.size(); i += step) {
          IProtoClient client = clients.get(position);
          Health address = health[position % health.length];
          position = (position + step) % clients.size();
          if (!client.isConnected()) {
            continue;
          }
          int generation;
          synchronized (address) {
            long delay = address.delay(clock);
            if (delay > 0) {
              wait = Math.min(wait, delay);
              continue;
            }
            generation = address.generation;
          }
          boolean timeout = false;
          try {
            return request.apply(client).join();
          } catch (CompletionException exc) {
            timeout = exc.getCause() instanceof TimeoutException;
            throw exc;
          } finally {
            address.finish(generation, timeout, clock);
          }
        }
        if (wait == Long.MAX_VALUE) {
          throw new IllegalStateException("No connected Tarantool instance available");
        }
        if (budget <= 0) {
          throw new IllegalStateException("No responsive Tarantool instance available");
        }
        try {
          TimeUnit.NANOSECONDS.sleep(Math.min(wait, budget));
          budget -= wait;
        } catch (InterruptedException exc) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("Interrupted waiting for Tarantool", exc);
        }
      }
    }
  }
}
