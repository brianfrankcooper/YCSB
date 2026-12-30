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

import io.tarantool.core.protocol.BoxIterator;
import org.msgpack.core.MessageUnpacker;
import site.ycsb.ByteIterator;

import java.io.IOException;
import java.util.Map;

/**
 * Requests to a space of a single Tarantool instance. A tuple is {key, fields}.
 */
class BoxRequests extends TarantoolRequests {
  private static final int PRIMARY_INDEX = 0;

  private final int space;

  BoxRequests(TarantoolConnections.Balancer balancer, int space) {
    super(balancer);
    this.space = space;
  }

  @Override
  MessageUnpacker get(String key) throws IOException {
    return select(key, 1, BoxIterator.EQ);
  }

  @Override
  MessageUnpacker scan(String startKey, int limit) throws IOException {
    return select(startKey, limit, BoxIterator.GE);
  }

  private MessageUnpacker select(String key, int limit, BoxIterator iterator) throws IOException {
    byte[] packedKey = packKey(key);
    return unpackData(balancer.execute(client -> client.select(space, PRIMARY_INDEX, packedKey, limit, 0, iterator)));
  }

  @Override
  void replace(String key, Map<String, ByteIterator> values) throws IOException {
    packer.clear();
    packer.packArrayHeader(2);
    packer.packString(key);
    packFields(values);
    balancer.execute(client -> client.replace(space, packer.toByteArray()));
  }

  @Override
  MessageUnpacker update(String key, Map<String, ByteIterator> values) throws IOException {
    byte[] packedKey = packKey(key);
    packer.clear();
    packUpdateOperations(values);
    return unpackData(balancer.execute(client -> client.update(space, PRIMARY_INDEX, packedKey, packer.toByteArray())));
  }

  @Override
  MessageUnpacker delete(String key) throws IOException {
    byte[] packedKey = packKey(key);
    return unpackData(balancer.execute(client -> client.delete(space, PRIMARY_INDEX, packedKey)));
  }

  private byte[] packKey(String key) throws IOException {
    packer.clear();
    packer.packArrayHeader(1);
    packer.packString(key);
    return packer.toByteArray();
  }
}
