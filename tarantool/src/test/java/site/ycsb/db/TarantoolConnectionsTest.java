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

import io.tarantool.core.IProtoClient;
import io.tarantool.core.protocol.IProtoResponse;
import org.junit.Test;
import site.ycsb.db.TarantoolConnections.Balancer;
import site.ycsb.db.TarantoolConnections.Health;

import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** Tests of request routing without a database. */
public class TarantoolConnectionsTest {
  private final List<IProtoClient> clients = Arrays.asList(client(true), client(true), client(true), client(true));
  private final Health[] health = {new Health(), new Health()};
  private long now;

  private static IProtoClient client(boolean connected) {
    return (IProtoClient) Proxy.newProxyInstance(IProtoClient.class.getClassLoader(),
        new Class<?>[] {IProtoClient.class},
        (proxy, method, args) -> {
          if ("isConnected".equals(method.getName())) {
            return connected;
          }
          throw new AssertionError(method);
        });
  }

  private Balancer balancer(int start) {
    return new Balancer(clients, health, start, false, () -> now);
  }

  private void success(int start, int expected) {
    balancer(start).execute(client -> {
      assertSame(clients.get(expected), client);
      return CompletableFuture.completedFuture(null);
    });
  }

  private void timeout(int start) {
    failure(start, new TimeoutException());
  }

  private void failure(int start, Exception cause) {
    CompletableFuture<IProtoResponse> failed = new CompletableFuture<>();
    failed.completeExceptionally(cause);
    try {
      balancer(start).execute(client -> {
        assertSame(clients.get(start), client);
        return failed;
      });
      fail("Expected the failure to reach the caller");
    } catch (CompletionException exc) {
      assertSame(cause, exc.getCause());
    }
  }

  @Test
  public void cooldownIsSharedByBalancersAndConnectionsOfOneAddress() {
    timeout(0);
    timeout(2);
    success(0, 1);
    now = TimeUnit.SECONDS.toNanos(5) - 1;
    success(2, 3);
    now++;
    balancer(0).execute(client -> {
      assertSame(clients.get(0), client);
      success(2, 3); // Only one recovery request at a time.
      return CompletableFuture.completedFuture(null);
    });
    success(2, 2);
  }

  @Test
  public void successBreaksTheTimeoutStreak() {
    timeout(0);
    success(2, 2);
    timeout(0);
    success(0, 0);
  }

  @Test
  public void otherErrorsAreNotTimeouts() {
    timeout(0);
    failure(2, new IllegalStateException());
    timeout(0);
    success(0, 0);
  }

  @Test
  public void waitingForAllRoutersIsInterruptible() {
    timeout(0);
    timeout(2);
    timeout(1);
    timeout(3);
    Thread.currentThread().interrupt();
    try {
      balancer(0).execute(client -> {
        throw new AssertionError("Sent a request during cooldown");
      });
      fail("Expected to wait for a router");
    } catch (IllegalStateException exc) {
      assertTrue(exc.getCause() instanceof InterruptedException);
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void lateCompletionCannotCancelCooldownAndFailedProbeRestartsIt() {
    balancer(0).execute(client -> {
      timeout(0);
      timeout(2);
      return CompletableFuture.completedFuture(null);
    });
    success(0, 1);
    now += TimeUnit.SECONDS.toNanos(5);
    timeout(2);
    success(0, 1);
    now += TimeUnit.SECONDS.toNanos(5);
    success(0, 0);
  }

  @Test(expected = IllegalStateException.class)
  public void validationNeverSubstitutesAnotherRouter() {
    clients.set(1, client(false));
    clients.set(3, client(false));
    success(1, 2);
    new Balancer(clients, health, 1, true, () -> now).execute(client -> {
      throw new AssertionError("Wrong router");
    });
  }
}
