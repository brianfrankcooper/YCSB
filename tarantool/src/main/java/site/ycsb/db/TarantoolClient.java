/**
 * Copyright (c) 2014 - 2026 YCSB Contributors. All rights reserved.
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

import io.tarantool.core.protocol.requests.IProtoAuth.AuthType;
import org.msgpack.core.MessageUnpacker;
import site.ycsb.ByteArrayByteIterator;
import site.ycsb.ByteIterator;
import site.ycsb.DB;
import site.ycsb.DBException;
import site.ycsb.Status;
import site.ycsb.workloads.CoreWorkload;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.Vector;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * YCSB binding for <a href="https://www.tarantool.io/">Tarantool</a>.
 *
 * <p>It works either with a space of a single instance or with a sharded space through the crud module.
 * The last field of a tuple is a map from YCSB field names to values.
 *
 * <p>The binding uses the low-level client of tarantool-java-sdk and encodes MessagePack itself to measure
 * the database rather than object mapping.
 */
public class TarantoolClient extends DB {
  private static final Logger LOGGER = Logger.getLogger(TarantoolClient.class.getName());

  static final String MODE_PROPERTY = "tarantool.mode";
  static final String HOST_PROPERTY = "tarantool.host";
  static final String PORT_PROPERTY = "tarantool.port";
  static final String SPACE_PROPERTY = "tarantool.space";
  static final String CONNECTIONS_PROPERTY = "tarantool.connections";
  static final String USER_PROPERTY = "tarantool.user";
  static final String PASSWORD_PROPERTY = "tarantool.password";
  static final String AUTH_PROPERTY = "tarantool.auth";
  static final String BOX_MODE = "box";
  static final String CRUD_MODE = "crud";
  static final String DEFAULT_HOST = "localhost";
  static final String DEFAULT_PORT = "3301";
  static final String DEFAULT_BOX_SPACE = "1024";
  static final String DEFAULT_CRUD_SPACE = "ycsb";
  static final String DEFAULT_CONNECTIONS = "1";

  /** Connections shared by all YCSB threads. Guarded by the class lock. */
  private static TarantoolConnections connections;
  private static Properties connectionSettings;
  private static final AtomicLong LAST_ERROR = new AtomicLong();
  private static final long ERROR_INTERVAL = TimeUnit.SECONDS.toNanos(5);
  /** Number of initialized bindings that use the connections. Guarded by the class lock. */
  private static int users;
  /** Number of balancers created for the connections. Guarded by the class lock. */
  private static int balancers;

  private TarantoolRequests requests;

  @Override
  public void init() throws DBException {
    Properties props = getProperties();
    synchronized (TarantoolClient.class) {
      try {
        if (requests != null) {
          throw new IllegalStateException("Client already initialized");
        }
        validateWorkload(props);
        Properties settings = new Properties();
        for (String name : props.stringPropertyNames()) {
          if (name.startsWith("tarantool.")) {
            settings.setProperty(name, props.getProperty(name));
          }
        }
        if (connections == null) {
          AuthType authType = authType(settings);
          connections = connect(settings);
          String user = settings.getProperty(USER_PROPERTY);
          if (user != null) {
            connections.authorize(user, settings.getProperty(PASSWORD_PROPERTY, ""), authType);
          }
          // Check every endpoint once, independently of the number of YCSB threads.
          for (int i = 0; i < connections.addressCount(); i++) {
            createRequests(settings, connections.validationBalancer(i)).get("");
          }
          connectionSettings = settings;
        } else if (!connectionSettings.equals(settings)) {
          throw new IllegalArgumentException("All clients sharing the pool must use the same Tarantool settings");
        }
        requests = createRequests(settings, connections.balancer(balancers++));
        users++;
      } catch (Exception exc) {
        closeUnused();
        throw new DBException("Can't initialize Tarantool connection", exc);
      }
    }
  }

  private static void validateWorkload(Properties props) {
    String prefix = props.getProperty(CoreWorkload.FIELD_NAME_PREFIX, CoreWorkload.FIELD_NAME_PREFIX_DEFAULT);
    try {
      TarantoolRequests.validateFieldName(prefix + "0");
    } catch (IllegalArgumentException exc) {
      throw new IllegalArgumentException("Invalid fieldnameprefix: " + exc.getMessage(), exc);
    }
    String count = props.getProperty(CoreWorkload.FIELD_COUNT_PROPERTY, CoreWorkload.FIELD_COUNT_PROPERTY_DEFAULT);
    if (Boolean.parseBoolean(props.getProperty(CoreWorkload.WRITE_ALL_FIELDS_PROPERTY))
        && Long.parseLong(count) > TarantoolRequests.MAX_UPDATE_OPERATIONS) {
      throw new IllegalArgumentException("With writeallfields=true, fieldcount must not exceed "
          + TarantoolRequests.MAX_UPDATE_OPERATIONS);
    }
  }

  private static TarantoolConnections connect(Properties props) throws Exception {
    int count = Integer.parseInt(props.getProperty(CONNECTIONS_PROPERTY, DEFAULT_CONNECTIONS));
    if (count < 1) {
      throw new IllegalArgumentException(CONNECTIONS_PROPERTY + " must be positive");
    }
    List<InetSocketAddress> addresses = addresses(props);
    if (addresses.size() > 1 && !CRUD_MODE.equals(props.getProperty(MODE_PROPERTY))) {
      throw new IllegalArgumentException("Several addresses need " + MODE_PROPERTY + "=" + CRUD_MODE);
    }
    return new TarantoolConnections(addresses, count, TarantoolSsl.createContext(props));
  }

  private static AuthType authType(Properties props) {
    String name = props.getProperty(AUTH_PROPERTY, AuthType.CHAP_SHA1.toString());
    for (AuthType type : AuthType.values()) {
      if (type.toString().equals(name)) {
        if (type == AuthType.PAP_SHA256 && !TarantoolSsl.isEnabled(props)) {
          throw new IllegalArgumentException(
              name + " sends the password as is, so it needs " + TarantoolSsl.SSL_PROPERTY + "=true");
        }
        return type;
      }
    }
    throw new IllegalArgumentException("Unknown " + AUTH_PROPERTY + ": " + name);
  }

  private static TarantoolRequests createRequests(Properties props, TarantoolConnections.Balancer balancer) {
    String mode = props.getProperty(MODE_PROPERTY, BOX_MODE);
    switch (mode) {
    case BOX_MODE:
      return new BoxRequests(balancer, Integer.parseInt(props.getProperty(SPACE_PROPERTY, DEFAULT_BOX_SPACE)));
    case CRUD_MODE:
      return new CrudRequests(balancer, props.getProperty(SPACE_PROPERTY, DEFAULT_CRUD_SPACE));
    default:
      throw new IllegalArgumentException("Unknown " + MODE_PROPERTY + ": " + mode);
    }
  }

  /** Parses a comma-separated list of hosts. Every host may have its own port. */
  static List<InetSocketAddress> addresses(Properties props) {
    int defaultPort = Integer.parseInt(props.getProperty(PORT_PROPERTY, DEFAULT_PORT));
    List<InetSocketAddress> result = new ArrayList<>();
    for (String address : props.getProperty(HOST_PROPERTY, DEFAULT_HOST).split(",", -1)) {
      String host = address.trim();
      int port = defaultPort;
      int colon = host.lastIndexOf(':');
      if (host.startsWith("[")) {
        int end = host.indexOf(']');
        if (end < 2 || !host.substring(1, end).contains(":")) {
          throw new IllegalArgumentException("Invalid IPv6 address: " + host);
        }
        if (end + 1 < host.length()) {
          if (host.charAt(end + 1) != ':') {
            throw new IllegalArgumentException("Expected a port after ']'");
          }
          port = Integer.parseInt(host.substring(end + 2));
        }
        host = host.substring(1, end);
      } else if (colon >= 0 && host.indexOf(':') == colon) {
        port = Integer.parseInt(host.substring(colon + 1));
        host = host.substring(0, colon);
      }
      if (host.isEmpty() || port == 0) {
        throw new IllegalArgumentException("Expected a host and a nonzero port in " + HOST_PROPERTY);
      }
      result.add(new InetSocketAddress(host, port));
    }
    return result;
  }

  @Override
  public void cleanup() throws DBException {
    synchronized (TarantoolClient.class) {
      if (requests == null) {
        return;
      }
      requests = null;
      users--;
      closeUnused();
    }
  }

  private static void closeUnused() throws DBException {
    if (connections == null || users > 0) {
      return;
    }
    try {
      connections.close();
    } catch (Exception exc) {
      throw new DBException("Can't close Tarantool connection", exc);
    } finally {
      connections = null;
      connectionSettings = null;
      balancers = 0;
      LAST_ERROR.set(0);
    }
  }

  @Override
  public Status read(String table, String key, Set<String> fields, Map<String, ByteIterator> result) {
    try {
      MessageUnpacker unpacker = requests.get(key);
      if (unpacker.unpackArrayHeader() == 0) {
        return Status.NOT_FOUND;
      }
      unpackRecord(unpacker, fields, result);
      return Status.OK;
    } catch (IOException | RuntimeException exc) {
      return error("Can't select element", exc);
    }
  }

  @Override
  public Status scan(String table, String startkey, int recordcount, Set<String> fields,
                     Vector<HashMap<String, ByteIterator>> result) {
    try {
      MessageUnpacker unpacker = requests.scan(startkey, recordcount);
      int records = unpacker.unpackArrayHeader();
      for (int i = 0; i < records; i++) {
        HashMap<String, ByteIterator> record = new HashMap<>();
        unpackRecord(unpacker, fields, record);
        result.add(record);
      }
      return Status.OK;
    } catch (IOException | RuntimeException exc) {
      return error("Can't select range elements", exc);
    }
  }

  @Override
  public Status insert(String table, String key, Map<String, ByteIterator> values) {
    try {
      // Replace, not insert, so that the load phase can be repeated.
      requests.replace(key, values);
      return Status.OK;
    } catch (IOException | RuntimeException exc) {
      return error("Can't insert element", exc);
    }
  }

  @Override
  public Status update(String table, String key, Map<String, ByteIterator> values) {
    try {
      return foundStatus(requests.update(key, values));
    } catch (IOException | RuntimeException exc) {
      return error("Can't update element", exc);
    }
  }

  @Override
  public Status delete(String table, String key) {
    try {
      return foundStatus(requests.delete(key));
    } catch (IOException | RuntimeException exc) {
      return error("Can't delete element", exc);
    }
  }

  private static void unpackRecord(MessageUnpacker unpacker, Set<String> fields,
                                   Map<String, ByteIterator> result) throws IOException {
    // The values are in the last field of the tuple.
    unpacker.skipValue(unpacker.unpackArrayHeader() - 1);
    int size = unpacker.unpackMapHeader();
    for (int i = 0; i < size; i++) {
      String name = unpacker.unpackString();
      if (fields == null || fields.contains(name)) {
        result.put(name, new ByteArrayByteIterator(unpacker.readPayload(unpacker.unpackBinaryHeader())));
      } else {
        unpacker.skipValue();
      }
    }
  }

  /** An update or a delete returns the affected tuple, if any. */
  private static Status foundStatus(MessageUnpacker unpacker) throws IOException {
    return unpacker.unpackArrayHeader() == 0 ? Status.NOT_FOUND : Status.OK;
  }

  private static Status error(String message, Exception exc) {
    // DBWrapper counts every error. Don't benchmark stderr during an outage.
    long last = LAST_ERROR.get();
    long now = System.nanoTime();
    if ((last == 0 || now - last >= ERROR_INTERVAL) && LAST_ERROR.compareAndSet(last, now)) {
      LOGGER.log(Level.SEVERE, message + " (logging at most once per 5 seconds)", exc);
    }
    return Status.ERROR;
  }
}
