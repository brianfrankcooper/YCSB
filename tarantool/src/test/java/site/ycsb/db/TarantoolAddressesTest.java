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

import org.junit.Test;
import site.ycsb.DBException;

import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Collections;
import java.util.Properties;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Tests of the address list.
 */
public class TarantoolAddressesTest {
  private final Properties props = new Properties();

  @Test
  public void defaultAddress() {
    assertEquals(Collections.singletonList(new InetSocketAddress("localhost", 3301)),
        TarantoolClient.addresses(props));
  }

  @Test
  public void severalAddresses() {
    props.setProperty(TarantoolClient.HOST_PROPERTY, "127.0.0.1:3302, 127.0.0.2,::1");
    props.setProperty(TarantoolClient.PORT_PROPERTY, "3303");
    assertEquals(Arrays.asList(new InetSocketAddress("127.0.0.1", 3302), new InetSocketAddress("127.0.0.2", 3303),
        new InetSocketAddress("::1", 3303)), TarantoolClient.addresses(props));
  }

  @Test
  public void ipv6WithPorts() {
    props.setProperty(TarantoolClient.HOST_PROPERTY, "[::1]:3302,[::1]:3303,[::1]");
    assertEquals(Arrays.asList(new InetSocketAddress("::1", 3302), new InetSocketAddress("::1", 3303),
        new InetSocketAddress("::1", 3301)), TarantoolClient.addresses(props));
  }

  @Test
  public void malformedEndpointsAreRejected() {
    for (String host : new String[] {"", " ,localhost", "localhost,,localhost", "localhost,", ":3301",
        "localhost:0", "localhost:", "[::1", "[::1]3302", "[]:3301", "[::1]:"}) {
      props.setProperty(TarantoolClient.HOST_PROPERTY, host);
      try {
        TarantoolClient.addresses(props);
        fail("Accepted invalid address: " + host);
      } catch (IllegalArgumentException expected) {
        assertTrue(expected.getMessage() != null);
      }
    }
  }

  @Test(expected = DBException.class)
  public void severalAddressesNeedCrud() throws DBException {
    props.setProperty(TarantoolClient.HOST_PROPERTY, "127.0.0.1:3302,127.0.0.1:3303");
    TarantoolClient client = new TarantoolClient();
    client.setProperties(props);
    client.init();
  }
}
