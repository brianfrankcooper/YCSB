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

import io.tarantool.core.protocol.ByteBodyValueWrapper;
import io.tarantool.core.protocol.IProtoResponse;
import io.tarantool.core.protocol.requests.IProtoConstant;
import org.msgpack.core.MessageBufferPacker;
import org.msgpack.core.MessagePack;
import org.msgpack.core.MessageUnpacker;
import site.ycsb.ByteIterator;

import java.io.IOException;
import java.util.Map;

/**
 * Requests that the binding sends to Tarantool. Isn't thread-safe.
 *
 * <p>Methods that return an unpacker leave it at the array of the selected or changed tuples.
 */
abstract class TarantoolRequests {
  static final int MAX_UPDATE_OPERATIONS = 4000;

  protected final TarantoolConnections.Balancer balancer;
  protected final MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();

  TarantoolRequests(TarantoolConnections.Balancer balancer) {
    this.balancer = balancer;
  }

  abstract MessageUnpacker get(String key) throws IOException;

  abstract MessageUnpacker scan(String startKey, int limit) throws IOException;

  abstract void replace(String key, Map<String, ByteIterator> values) throws IOException;

  abstract MessageUnpacker update(String key, Map<String, ByteIterator> values) throws IOException;

  abstract MessageUnpacker delete(String key) throws IOException;

  // Tarantool paths allow either quote as a delimiter but don't support escaping it.
  static void validateFieldName(String name) {
    if (name.isEmpty() || (name.indexOf('"') >= 0 && name.indexOf('\'') >= 0)) {
      throw new IllegalArgumentException("Tarantool field names must be nonempty and cannot contain both "
          + "single and double quotes");
    }
  }

  protected void packFields(Map<String, ByteIterator> values) throws IOException {
    packer.packMapHeader(values.size());
    for (Map.Entry<String, ByteIterator> entry : values.entrySet()) {
      validateFieldName(entry.getKey());
      packer.packString(entry.getKey());
      packBinary(entry.getValue());
    }
  }

  protected void packUpdateOperations(Map<String, ByteIterator> values) throws IOException {
    if (values.size() > MAX_UPDATE_OPERATIONS) {
      throw new IllegalArgumentException("Tarantool can update at most " + MAX_UPDATE_OPERATIONS + " fields at once");
    }
    packer.packArrayHeader(values.size());
    for (Map.Entry<String, ByteIterator> entry : values.entrySet()) {
      String name = entry.getKey();
      validateFieldName(name);
      char quote = name.indexOf('"') >= 0 ? '\'' : '"';
      packer.packArrayHeader(3);
      packer.packString("=");
      packer.packString("fields[" + quote + name + quote + "]");
      packBinary(entry.getValue());
    }
  }

  private void packBinary(ByteIterator value) throws IOException {
    byte[] bytes = value.toArray();
    packer.packBinaryHeader(bytes.length);
    packer.writePayload(bytes);
  }

  protected static MessageUnpacker unpackData(IProtoResponse response) {
    ByteBodyValueWrapper data = response.getByteBodyValue(IProtoConstant.IPROTO_DATA);
    return MessagePack.newDefaultUnpacker(data.getPacket(), data.getOffset(), data.getValueLength());
  }
}
