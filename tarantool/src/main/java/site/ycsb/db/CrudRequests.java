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

import org.msgpack.core.MessageUnpacker;
import site.ycsb.ByteIterator;

import java.io.IOException;
import java.util.Map;

/**
 * Requests to a sharded space through the crud module of vshard routers. A tuple is {key, bucket_id, fields}.
 */
class CrudRequests extends TarantoolRequests {
  private final String space;

  CrudRequests(TarantoolConnections.Balancer balancer, String space) {
    super(balancer);
    this.space = space;
  }

  @Override
  MessageUnpacker get(String key) throws IOException {
    startArguments(2);
    packer.packString(key);
    return callForRows("crud.get");
  }

  @Override
  MessageUnpacker scan(String startKey, int limit) throws IOException {
    startArguments(3);
    packer.packArrayHeader(1);
    packer.packArrayHeader(3);
    packer.packString(">=");
    packer.packString("key");
    packer.packString(startKey);
    packer.packMapHeader(1);
    packer.packString("first");
    packer.packInt(limit);
    return callForRows("crud.select");
  }

  @Override
  void replace(String key, Map<String, ByteIterator> values) throws IOException {
    startArguments(3);
    packer.packArrayHeader(3);
    packer.packString(key);
    packer.packNil(); // The router calculates bucket_id.
    packFields(values);
    packer.packMapHeader(1);
    packer.packString("noreturn");
    packer.packBoolean(true);
    call("crud.replace");
  }

  @Override
  MessageUnpacker update(String key, Map<String, ByteIterator> values) throws IOException {
    startArguments(4);
    packer.packString(key);
    packUpdateOperations(values);
    packReturnOnlyKey();
    return callForRows("crud.update");
  }

  @Override
  MessageUnpacker delete(String key) throws IOException {
    startArguments(3);
    packer.packString(key);
    packReturnOnlyKey();
    return callForRows("crud.delete");
  }

  private void startArguments(int count) throws IOException {
    packer.clear();
    packer.packArrayHeader(count);
    packer.packString(space);
  }

  /** The key is enough to find out whether the record exists. */
  private void packReturnOnlyKey() throws IOException {
    packer.packMapHeader(1);
    packer.packString("fields");
    packer.packArrayHeader(1);
    packer.packString("key");
  }

  /**
   * Calls a function that returns either a result or nil and an error.
   *
   * @return an unpacker at the result, or null if there is neither a result nor an error.
   */
  private MessageUnpacker call(String function) throws IOException {
    MessageUnpacker unpacker = unpackData(balancer.execute(client -> client.call(function, packer.toByteArray())));
    int values = unpacker.unpackArrayHeader();
    if (values == 0) {
      return null;
    }
    if (!unpacker.tryUnpackNil()) {
      return unpacker;
    }
    if (values > 1 && !unpacker.tryUnpackNil()) {
      throw new IOException(function + " failed: " + unpacker.unpackValue());
    }
    return null;
  }

  private MessageUnpacker callForRows(String function) throws IOException {
    MessageUnpacker unpacker = call(function);
    if (unpacker != null) {
      for (int i = unpacker.unpackMapHeader(); i > 0; i--) {
        if ("rows".equals(unpacker.unpackString())) {
          return unpacker;
        }
        unpacker.skipValue();
      }
    }
    throw new IOException(function + " returned no rows");
  }
}
