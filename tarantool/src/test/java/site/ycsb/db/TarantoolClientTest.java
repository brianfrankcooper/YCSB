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

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import site.ycsb.BasicDB;
import site.ycsb.ByteArrayByteIterator;
import site.ycsb.ByteIterator;
import site.ycsb.DBException;
import site.ycsb.Status;
import site.ycsb.WorkloadException;
import site.ycsb.measurements.Measurements;
import site.ycsb.workloads.CoreWorkload;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.Vector;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeTrue;

/**
 * Run against a disposable Tarantool instance with -Dtarantool.integration=true and -Dtarantool.host=host:port.
 * Other system properties with the tarantool. prefix are passed to the binding.
 */
public class TarantoolClientTest {
  private static final String TABLE = "usertable";
  private static final byte[] BINARY = {0, 1, (byte) 0x80, (byte) 0xff};

  private final String prefix = UUID.randomUUID().toString();
  private final String key1 = prefix + "1";
  private final String key2 = prefix + "2";
  private final String key3 = prefix + "3";
  private final Properties props = new Properties();
  private TarantoolClient db;

  @Before
  public void setUp() throws DBException {
    assumeTrue(Boolean.getBoolean("tarantool.integration"));
    String host = System.getProperty(TarantoolClient.HOST_PROPERTY);
    assertTrue("Set -Dtarantool.host to a disposable Tarantool instance", host != null && !host.trim().isEmpty());
    for (String name : System.getProperties().stringPropertyNames()) {
      if (name.startsWith("tarantool.")) {
        props.setProperty(name, System.getProperty(name));
      }
    }
    db = open();
  }

  @After
  public void tearDown() throws DBException {
    if (db != null) {
      try {
        for (String key : new String[] {key1, key2, key3}) {
          Status status = db.delete(TABLE, key);
          assertTrue("Can't clean up " + key, status == Status.OK || status == Status.NOT_FOUND);
        }
      } finally {
        db.cleanup();
      }
    }
  }

  private TarantoolClient open() throws DBException {
    TarantoolClient result = new TarantoolClient();
    result.setProperties(props);
    result.init();
    return result;
  }

  private static Map<String, ByteIterator> values(String... namesAndValues) {
    Map<String, ByteIterator> result = new HashMap<>();
    for (int i = 0; i < namesAndValues.length; i += 2) {
      result.put(namesAndValues[i], new ByteArrayByteIterator(namesAndValues[i + 1].getBytes()));
    }
    return result;
  }

  private static Map<String, String> strings(Map<String, ByteIterator> record) {
    Map<String, String> result = new HashMap<>();
    record.forEach((name, value) -> result.put(name, value.toString()));
    return result;
  }

  private Map<String, String> read(String key) {
    Map<String, ByteIterator> result = new HashMap<>();
    assertEquals(Status.OK, db.read(TABLE, key, null, result));
    return strings(result);
  }

  @Test
  public void readReturnsInsertedFields() {
    assertEquals(Status.OK, db.insert(TABLE, key1, values("field0", "a", "field1", "b")));
    assertEquals(strings(values("field0", "a", "field1", "b")), read(key1));

    Map<String, ByteIterator> result = new HashMap<>();
    assertEquals(Status.OK, db.read(TABLE, key1, Collections.singleton("field1"), result));
    assertEquals(strings(values("field1", "b")), strings(result));
  }

  @Test
  public void insertRetryPreservesStoredFields() throws WorkloadException {
    Properties settings = new Properties();
    settings.setProperty(CoreWorkload.DATA_INTEGRITY_PROPERTY, "true");
    settings.setProperty(CoreWorkload.FIELD_COUNT_PROPERTY, "2");
    settings.setProperty(CoreWorkload.FIELD_LENGTH_PROPERTY, "100");
    settings.setProperty(CoreWorkload.INSERTION_RETRY_LIMIT, "1");
    settings.setProperty(CoreWorkload.INSERTION_RETRY_INTERVAL, "0");
    Measurements.setProperties(settings);
    CoreWorkload workload = new CoreWorkload();
    workload.init(settings);

    class LostAcknowledgement extends BasicDB {
      private int attempts;
      private final Map<String, ByteIterator> original = new HashMap<>();

      @Override
      public Status insert(String table, String key, Map<String, ByteIterator> values) {
        // Use the test's private key for both writes, not the workload's user key.
        assertEquals(Status.OK, db.insert(table, key1, values));
        if (++attempts == 1) {
          assertEquals(Status.OK, db.read(table, key1, null, original));
          return Status.ERROR; // The write succeeded, but the client lost the acknowledgement.
        }
        return Status.OK;
      }
    }

    LostAcknowledgement client = new LostAcknowledgement();
    assertTrue(workload.doInsert(client, null));
    assertEquals(2, client.attempts);
    Map<String, ByteIterator> stored = new HashMap<>();
    assertEquals(Status.OK, db.read(TABLE, key1, null, stored));
    assertEquals(2, stored.size());
    for (String field : new String[] {"field0", "field1"}) {
      byte[] expected = client.original.get(field).toArray();
      assertEquals(100, expected.length);
      assertArrayEquals(field, expected, stored.get(field).toArray());
    }
  }

  @Test
  public void binaryValuesArePreserved() {
    db.insert(TABLE, key1, Collections.singletonMap("field0", new ByteArrayByteIterator(BINARY)));
    Map<String, ByteIterator> result = new HashMap<>();
    db.read(TABLE, key1, null, result);
    assertArrayEquals(BINARY, result.get("field0").toArray());
  }

  @Test
  public void updateKeepsOtherFields() {
    db.insert(TABLE, key1, values("field0", "a", "my-field", "b"));
    assertEquals(Status.OK, db.update(TABLE, key1, values("my-field", "c")));
    assertEquals(strings(values("field0", "a", "my-field", "c")), read(key1));
  }

  @Test
  public void missingRecordIsNotFound() {
    assertEquals(Status.NOT_FOUND, db.read(TABLE, key1, null, new HashMap<>()));
    assertEquals(Status.NOT_FOUND, db.update(TABLE, key1, values("field0", "a")));
    assertEquals(Status.NOT_FOUND, db.delete(TABLE, key1));
  }

  @Test
  public void deleteRemovesRecord() {
    db.insert(TABLE, key1, values("field0", "a"));
    assertEquals(Status.OK, db.delete(TABLE, key1));
    assertEquals(Status.NOT_FOUND, db.read(TABLE, key1, null, new HashMap<>()));
  }

  @Test
  public void scanStartsFromGivenKey() {
    db.insert(TABLE, key1, values("field0", "a"));
    db.insert(TABLE, key2, values("field0", "b"));
    db.insert(TABLE, key3, values("field0", "c"));
    Vector<HashMap<String, ByteIterator>> result = new Vector<>();
    assertEquals(Status.OK, db.scan(TABLE, key1, 2, null, result));
    assertEquals(2, result.size());
    assertEquals("a", result.get(0).get("field0").toString());
    assertEquals("b", result.get(1).get("field0").toString());
  }

  @Test
  public void clientStaysOpenWhileUsed() throws DBException {
    TarantoolClient other = open();
    other.cleanup();
    other.cleanup();
    assertEquals(Status.OK, db.insert(TABLE, key1, values("field0", "a")));
  }

  @Test
  public void differentUserFailsInit() throws DBException {
    assertInitFails(TarantoolClient.USER_PROPERTY, "other-" + prefix);
    assertEquals(Status.OK, db.insert(TABLE, key1, values("field0", "a")));
  }

  @Test
  public void missingSpaceFailsInit() throws DBException {
    // Exercise the server-side check, not the settings check on a shared pool.
    db.cleanup();
    db = null;
    assertInitFails(TarantoolClient.SPACE_PROPERTY, "1025");
    db = open();
  }

  private void assertInitFails(String property, String value) throws DBException {
    Properties changed = new Properties();
    changed.putAll(props);
    changed.setProperty(property, value);
    TarantoolClient other = new TarantoolClient();
    other.setProperties(changed);
    try {
      other.init();
      fail("Expected DBException for a different " + property);
    } catch (DBException expected) {
      assertTrue(expected.getCause() != null);
    } finally {
      other.cleanup();
    }
  }
}
