/**                                                                                                                                                                                
 * Copyright (c) 2016-2026 YCSB contributors. All rights reserved.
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
package site.ycsb.workloads;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertTrue;

import java.io.ByteArrayOutputStream;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.Vector;

import org.apache.htrace.core.Tracer;
import org.testng.annotations.Test;

import site.ycsb.BasicDB;
import site.ycsb.ByteIterator;
import site.ycsb.DBWrapper;
import site.ycsb.RandomByteIterator;
import site.ycsb.Status;
import site.ycsb.WorkloadException;
import site.ycsb.generator.DiscreteGenerator;
import site.ycsb.measurements.Measurements;
import site.ycsb.measurements.exporter.TextMeasurementsExporter;

public class TestCoreWorkload {

  private CoreWorkload getWorkload(Properties p) throws WorkloadException {
    Measurements.setProperties(p);
    CoreWorkload workload = new CoreWorkload();
    workload.init(p);
    return workload;
  }

  @Test
  public void retryReplaysConsumedRandomFields() throws WorkloadException {
    Properties p = new Properties();
    p.setProperty(CoreWorkload.INSERTION_RETRY_LIMIT, "1");
    p.setProperty(CoreWorkload.INSERTION_RETRY_INTERVAL, "0");
    p.setProperty(CoreWorkload.FIELD_COUNT_PROPERTY, "2");
    p.setProperty(CoreWorkload.FIELD_LENGTH_PROPERTY, "17");
    CoreWorkload workload = getWorkload(p);
    BasicDB db = new BasicDB() {
      private final Map<String, byte[]> original = new HashMap<>();
      private final Map<String, ByteIterator> consumed = new HashMap<>();
      private String firstKey;

      @Override
      public Status insert(String table, String key, Map<String, ByteIterator> values) {
        assertEquals(values.size(), 2);
        if (firstKey == null) {
          firstKey = key;
          consumed.putAll(values);
          values.forEach((field, value) -> original.put(field, value.toArray()));
          return Status.ERROR;
        }
        assertEquals(key, firstKey);
        assertEquals(values.keySet(), original.keySet());
        values.forEach((field, value) -> {
          byte[] bytes = value.toArray();
          assertEquals(bytes.length, 17);
          assertEquals(bytes, original.get(field));
          assertNotSame(value, consumed.get(field));
        });
        return Status.OK;
      }
    };
    assertTrue(workload.doInsert(db, null));
  }

  @Test
  public void retryPreservesDeterministicStrings() throws WorkloadException {
    Properties p = new Properties();
    p.setProperty(CoreWorkload.INSERTION_RETRY_LIMIT, "1");
    p.setProperty(CoreWorkload.INSERTION_RETRY_INTERVAL, "0");
    p.setProperty(CoreWorkload.DATA_INTEGRITY_PROPERTY, "true");
    p.setProperty(CoreWorkload.FIELD_NAME_PREFIX, "é");
    CoreWorkload workload = getWorkload(p);
    assertTrue(workload.doInsert(new BasicDB() {
      private int attempts;

      @Override
      public Status insert(String table, String key, Map<String, ByteIterator> values) {
        ByteIterator field = values.get("é0");
        assertTrue(field.toString().startsWith(key + ":é0:"));
        field.toArray();
        return ++attempts == 1 ? Status.ERROR : Status.OK;
      }
    }, null));
  }

  @Test
  public void insertWithoutRetriesKeepsLazyValues() throws WorkloadException {
    CoreWorkload workload = getWorkload(new Properties());
    assertTrue(workload.doInsert(new BasicDB() {
      @Override
      public Status insert(String table, String key, Map<String, ByteIterator> values) {
        assertTrue(values.get("field0") instanceof RandomByteIterator);
        return Status.OK;
      }
    }, null));
  }

  @Test
  public void scanMeasuresOnlySuccessfulNonemptyResults() throws Exception {
    CoreWorkload workload = getWorkload(new Properties());
    BasicDB db = new BasicDB() {
      private int calls;

      @Override
      public Status scan(String table, String startkey, int count, Set<String> fields,
                         Vector<HashMap<String, ByteIterator>> result) {
        if (++calls > 2) {
          result.add(new HashMap<>());
        }
        return calls % 2 == 0 ? Status.OK : Status.ERROR;
      }
    };
    try (Tracer tracer = new Tracer.Builder("test").build()) {
      DBWrapper wrapper = new DBWrapper(db, tracer);
      for (int i = 0; i < 4; i++) {
        workload.doTransactionScan(wrapper);
      }
    }
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    try (TextMeasurementsExporter exporter = new TextMeasurementsExporter(output)) {
      Measurements.getMeasurements().exportMeasurements(exporter);
    }
    String report = output.toString();
    assertTrue(report.contains("[SCAN], Return=ERROR, 2"), report);
    assertTrue(report.contains("[SCAN], Return=OK, 2"), report);
    assertTrue(report.contains("[SCAN-LATENCY-PER-RECORD], Operations, 1"), report);
  }

  @Test
  public void createOperationChooser() {
    final Properties p = new Properties();
    p.setProperty(CoreWorkload.READ_PROPORTION_PROPERTY, "0.20");
    p.setProperty(CoreWorkload.UPDATE_PROPORTION_PROPERTY, "0.20");
    p.setProperty(CoreWorkload.INSERT_PROPORTION_PROPERTY, "0.20");
    p.setProperty(CoreWorkload.SCAN_PROPORTION_PROPERTY, "0.20");
    p.setProperty(CoreWorkload.READMODIFYWRITE_PROPORTION_PROPERTY, "0.20");
    final DiscreteGenerator generator = CoreWorkload.createOperationGenerator(p);
    final int[] counts = new int[5];
    
    for (int i = 0; i < 100; ++i) {
      switch (generator.nextString()) {
      case "READ":
        ++counts[0];
        break;
      case "UPDATE":
        ++counts[1];
        break;
      case "INSERT": 
        ++counts[2];
        break;
      case "SCAN":
        ++counts[3];
        break;
      default:
        ++counts[4];
      } 
    }
    
    for (int i : counts) {
      // Doesn't do a wonderful job of equal distribution, but in a hundred, if we 
      // don't see at least one of each operation then the generator is really broke.
      assertTrue(i > 1);
    }
  }
  
  @Test (expectedExceptions = IllegalArgumentException.class)
  public void createOperationChooserNullProperties() {
    CoreWorkload.createOperationGenerator(null);
  }
}