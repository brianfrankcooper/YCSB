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

import io.netty.handler.ssl.DelegatingSslContext;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;

import java.io.File;
import java.util.Properties;
import java.util.logging.Level;
import java.util.logging.Logger;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;

/**
 * SSL settings of the binding.
 */
final class TarantoolSsl {
  private static final Logger LOGGER = Logger.getLogger(TarantoolSsl.class.getName());

  static final String SSL_PROPERTY = "tarantool.ssl";
  static final String CA_PROPERTY = "tarantool.ssl.ca";
  static final String CERT_PROPERTY = "tarantool.ssl.cert";
  static final String KEY_PROPERTY = "tarantool.ssl.key";
  static final String VERIFY_PROPERTY = "tarantool.ssl.verify";

  private TarantoolSsl() {
  }

  static boolean isEnabled(Properties props) {
    return flag(props, SSL_PROPERTY, false);
  }

  private static boolean flag(Properties props, String name, boolean defaultValue) {
    String value = props.getProperty(name);
    if (value == null) {
      return defaultValue;
    }
    if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
      throw new IllegalArgumentException(name + " must be true or false");
    }
    return Boolean.parseBoolean(value);
  }

  /**
   * Creates a context for client connections.
   *
   * @return the context, or null if SSL is turned off.
   */
  static SslContext createContext(Properties props) throws SSLException {
    if (!isEnabled(props)) {
      for (String name : props.stringPropertyNames()) {
        if (name.startsWith(SSL_PROPERTY + ".")) {
          // Don't send data unencrypted when encryption is obviously expected.
          throw new IllegalArgumentException(name + " needs " + SSL_PROPERTY + "=true");
        }
      }
      return null;
    }

    SslContextBuilder builder = SslContextBuilder.forClient();
    String ca = props.getProperty(CA_PROPERTY);
    if (!flag(props, VERIFY_PROPERTY, true)) {
      builder.trustManager(InsecureTrustManagerFactory.INSTANCE).endpointIdentificationAlgorithm(null);
    } else if (ca != null) {
      builder.trustManager(new File(ca));
    }

    String cert = props.getProperty(CERT_PROPERTY);
    String key = props.getProperty(KEY_PROPERTY);
    if ((cert == null) != (key == null)) {
      throw new IllegalArgumentException(CERT_PROPERTY + " and " + KEY_PROPERTY + " must be set together");
    }
    if (cert != null) {
      builder.keyManager(new File(cert), new File(key));
    }
    return new LoggingSslContext(builder.build());
  }

  /** The SDK only reports that the connection is closed, so log why the handshake has failed. */
  private static final class LoggingSslContext extends DelegatingSslContext {
    private LoggingSslContext(SslContext context) {
      super(context);
    }

    @Override
    protected void initEngine(SSLEngine engine) {
      // The engine is already configured.
    }

    @Override
    protected void initHandler(SslHandler handler) {
      handler.handshakeFuture().addListener(future -> {
          if (!future.isSuccess()) {
            LOGGER.log(Level.SEVERE, "SSL handshake failed", future.cause());
          }
        });
    }
  }
}
