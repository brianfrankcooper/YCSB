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
import org.msgpack.core.MessagePack;
import org.msgpack.core.MessageUnpacker;
import site.ycsb.ByteArrayByteIterator;
import site.ycsb.ByteIterator;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * Tests of the field encoding shared by box and crud requests.
 */
public class TarantoolRequestsTest {
  private final TarantoolRequests requests = new BoxRequests(null, 1024);

  private static Map<String, ByteIterator> field(String name) {
    return Collections.singletonMap(name, new ByteArrayByteIterator(new byte[] {1}));
  }

  @Test
  public void updateQuotesTheWholeMapKey() throws IOException {
    assertPath("a\"][\"b", "fields['a\"][\"b']");
    assertPath("a'b.c\\d", "fields[\"a'b.c\\d\"]");
  }

  private void assertPath(String name, String path) throws IOException {
    requests.packer.clear();
    requests.packUpdateOperations(field(name));
    try (MessageUnpacker unpacker = MessagePack.newDefaultUnpacker(requests.packer.toByteArray())) {
      assertEquals(1, unpacker.unpackArrayHeader());
      assertEquals(3, unpacker.unpackArrayHeader());
      assertEquals("=", unpacker.unpackString());
      assertEquals(path, unpacker.unpackString());
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void loadRejectsBothQuotes() throws IOException {
    requests.packFields(field("a'\"b"));
  }

  @Test(expected = IllegalArgumentException.class)
  public void updateRejectsBothQuotes() throws IOException {
    requests.packUpdateOperations(field("a'\"b"));
  }

  @Test(expected = IllegalArgumentException.class)
  public void loadRejectsEmptyFieldName() throws IOException {
    requests.packFields(field(""));
  }

  private static Map<String, ByteIterator> fields(int count) {
    Map<String, ByteIterator> values = new HashMap<>();
    for (int i = 0; i < count; i++) {
      values.put("field" + i, new ByteArrayByteIterator(new byte[] {1}));
    }
    return values;
  }

  @Test
  public void updateAccepts4000OperationsInOneArray() throws IOException {
    requests.packUpdateOperations(fields(4000));
    try (MessageUnpacker unpacker = MessagePack.newDefaultUnpacker(requests.packer.toByteArray())) {
      assertEquals(4000, unpacker.unpackArrayHeader());
      unpacker.skipValue(4000);
      assertFalse(unpacker.hasNext());
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void updateRejects4001Operations() throws IOException {
    requests.packUpdateOperations(fields(4001));
  }
}
