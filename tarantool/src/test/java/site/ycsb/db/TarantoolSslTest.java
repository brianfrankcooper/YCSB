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
import javax.net.ssl.SSLException;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Tests of the SSL settings.
 */
public class TarantoolSslTest {
  private final Properties props = new Properties();

  @Test
  public void sslIsOffByDefault() throws SSLException {
    assertNull(TarantoolSsl.createContext(props));
  }

  @Test
  public void sslWithDefaultSettings() throws SSLException {
    props.setProperty(TarantoolSsl.SSL_PROPERTY, "true");
    assertNotNull(TarantoolSsl.createContext(props));
  }

  @Test(expected = IllegalArgumentException.class)
  public void sslSettingsNeedSsl() throws SSLException {
    props.setProperty(TarantoolSsl.CA_PROPERTY, "ca.crt");
    TarantoolSsl.createContext(props);
  }

  @Test(expected = IllegalArgumentException.class)
  public void invalidSslFlagMustNotDisableEncryption() throws SSLException {
    props.setProperty(TarantoolSsl.SSL_PROPERTY, "treu");
    TarantoolSsl.createContext(props);
  }

  @Test
  public void onlyExplicitFalseDisablesVerification() throws SSLException {
    props.setProperty(TarantoolSsl.SSL_PROPERTY, "true");
    for (String value : new String[] {"treu", "true ", "", "0"}) {
      props.setProperty(TarantoolSsl.VERIFY_PROPERTY, value);
      try {
        TarantoolSsl.createContext(props);
        fail("Accepted invalid verification setting: " + value);
      } catch (IllegalArgumentException expected) {
        assertTrue(expected.getMessage().contains(TarantoolSsl.VERIFY_PROPERTY));
      }
    }
    props.setProperty(TarantoolSsl.VERIFY_PROPERTY, "false");
    assertNotNull(TarantoolSsl.createContext(props));
  }

  @Test
  public void papNeedsSsl() {
    props.setProperty(TarantoolClient.USER_PROPERTY, "user");
    props.setProperty(TarantoolClient.AUTH_PROPERTY, "pap-sha256");
    TarantoolClient client = new TarantoolClient();
    client.setProperties(props);
    try {
      client.init();
      fail("DBException is expected.");
    } catch (DBException exc) {
      assertTrue(exc.getCause() instanceof IllegalArgumentException);
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void certificateNeedsKey() throws SSLException {
    props.setProperty(TarantoolSsl.SSL_PROPERTY, "true");
    props.setProperty(TarantoolSsl.CERT_PROPERTY, "client.crt");
    TarantoolSsl.createContext(props);
  }
}
