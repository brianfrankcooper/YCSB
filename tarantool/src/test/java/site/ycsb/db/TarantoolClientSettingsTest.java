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

import java.util.Properties;

import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** Tests that don't require a Tarantool instance. */
public class TarantoolClientSettingsTest {
  private final TarantoolClient client = new TarantoolClient();
  private final Properties props = new Properties();

  private void expectInvalid(String property) throws DBException {
    props.setProperty("tarantool.host", "127.0.0.1:0");
    client.setProperties(props);
    try {
      client.init();
      fail("Expected a configuration error");
    } catch (DBException e) {
      assertTrue(e.getCause().getMessage(), e.getCause().getMessage().contains(property));
    } finally {
      client.cleanup();
    }
  }

  @Test
  public void rejectWideUpdatesBeforeConnecting() throws DBException {
    props.setProperty("fieldcount", "4001");
    props.setProperty("writeallfields", "true");
    expectInvalid("fieldcount");
  }

  @Test
  public void rejectInvalidFieldPrefixBeforeConnecting() throws DBException {
    props.setProperty("fieldnameprefix", "a'\"b");
    expectInvalid("fieldnameprefix");
  }

  @Test
  public void rejectEmptyConnectionPool() throws DBException {
    props.setProperty("tarantool.connections", "0");
    expectInvalid("tarantool.connections");
  }
}
