/**
 * Copyright (c) 2026 YCSB contributors. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you
 * may not use this file except in compliance with the License. You
 * may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
 * implied. See the License for the specific language governing
 * permissions and limitations under the License. See accompanying
 * LICENSE file.
 */
package site.ycsb;

import static org.testng.Assert.assertEquals;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import org.testng.annotations.Test;

public class TestCommandLine {
  public static class TrackingDB extends BasicDB {
    private static int cleanups;

    @Override
    public void init() {
      cleanups = 0;
    }

    @Override
    public void cleanup() {
      cleanups++;
    }
  }

  private void runClient(String input) {
    InputStream original = System.in;
    try {
      System.setIn(new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)));
      CommandLine.main(new String[]{"-db", TrackingDB.class.getName()});
    } finally {
      System.setIn(original);
      assertEquals(TrackingDB.cleanups, 1);
    }
  }

  @Test
  public void cleanupOnQuit() {
    runClient("quit\n");
  }

  @Test
  public void cleanupOnEof() {
    runClient("");
  }

  @Test(expectedExceptions = NumberFormatException.class)
  public void cleanupOnCommandFailure() {
    runClient("scan key invalid\n");
  }
}
