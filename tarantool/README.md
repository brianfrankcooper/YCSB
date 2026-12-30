<!--
Copyright (c) 2015 - 2026 YCSB contributors. All rights reserved.

Licensed under the Apache License, Version 2.0 (the "License"); you
may not use this file except in compliance with the License. You
may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
implied. See the License for the specific language governing
permissions and limitations under the License. See accompanying
LICENSE file.
-->

# Tarantool

## Introduction

Tarantool is a NoSQL In-Memory database.
It's distributed under BSD licence and is hosted on [github][tarantool-github].

Tarantool features:

* Defferent index types with iterators:
	- HASH (the fastest)
	- TREE (range and ordered retreival)
	- BITSET (bit mask search)
	- RTREE (geo search)
* multipart keys for HASH and TREE indexes
* Data persistence with by Write Ahead Log (WAL) and snapshots.
* asynchronous master-master replication, hot standby.
* coroutines and async. IO are used to implement high-performance lock-free access to data.
  - socket-io/file-io with yeilds from lua
* stored procedures in Lua (Using LuaJIT)
* supports plugins written on C/C++ (Have two basic plugins for working with MySQL and PostgreSQL)
* Authentication and access control

## Quick start

[Install Tarantool][tarantool-download]. The binding is tested with Tarantool 2.11 and 3.9. From the YCSB root, set `CONF` to the absolute path for your distribution:

* Tarantool binding archive: `CONF="$PWD/conf"`
* Full YCSB archive: `CONF="$PWD/tarantool-binding/conf"`
* Source checkout: `CONF="$PWD/tarantool/src/main/conf"`

The examples listen on `127.0.0.1`, allow local `guest` access to benchmark data and use the default write-ahead log. Disabling the log can improve write throughput but risks losing acknowledged writes on restart. Compare runs with the same durability settings.

### 1. Start Tarantool

Use an empty working directory. If you have data from an older binding, see [Data model](#data-model) first.

    mkdir ycsb-data && cd ycsb-data
    tarantool "$CONF/tarantool-tree.lua"

`tarantool-hash.lua` creates a HASH index instead of a TREE one. HASH indexes don't support range requests, so scans (`workloade`) fail with it.

### 2. Run YCSB

In another terminal, load the data from the YCSB root:

    ./bin/ycsb load tarantool -s -P workloads/workloada

Then, run the workload:

    ./bin/ycsb run tarantool -s -P workloads/workloada

See the next section for the list of configuration parameters for Tarantool.

## Sharded cluster

With `tarantool.mode=crud` YCSB works with a [vshard][vshard] cluster: it calls functions of the [crud][crud] module on the routers. The `conf/tarantool-crud` directory contains an example with two routers and two storages for Tarantool 3.x. To start it, you need [tt][tt], `git` and `unzip`:

    mkdir ycsb-cluster && cd ycsb-cluster
    tt init
    cp -r "$CONF/tarantool-crud" instances.enabled/ycsb
    tt build ycsb
    tt start ycsb

From the YCSB root, pass the mode and all the routers to YCSB:

    ./bin/ycsb load tarantool -s -P workloads/workloada -p tarantool.mode=crud -p tarantool.host=localhost:3301,localhost:3302
    ./bin/ycsb run tarantool -s -P workloads/workloada -p tarantool.mode=crud -p tarantool.host=localhost:3301,localhost:3302

At startup the binding checks `crud.get` on every router. Each thread then uses the routers in turn, skipping disconnected clients. After two consecutive request timeouts, the binding skips that router for five seconds before trying it again.

The binding reports failed operations to YCSB without replaying them: a timed-out write may already have taken effect. By default a failed insert stops the loading thread. YCSB can retry inserts during `load` if you set `core_workload_insertion_retry_limit`.

Scans (`workloade`) are sent to all the storages because the records are sharded by the hash of the key.

If YCSB connects as a user other than `guest`, grant the user the same privileges as `guest` has in `config.yaml`, both on the routers and on the storages.

## Tarantool Configuration Parameters

#### 'tarantool.mode' (default : 'box')
`box` to work with a space of a single instance, `crud` to work with a sharded cluster
#### 'tarantool.host' (default : 'localhost')
The host to connect to. In `crud` mode, use a comma-separated list of routers, each with its own optional port: `host1:3301,host2:3302`. Enclose IPv6 literals in brackets when specifying a port, e.g. `[::1]:3302`.
#### 'tarantool.port' (default : 3301)
Which port YCSB must use for the hosts without a port
#### 'tarantool.space' (default : 1024 in the `box` mode, 'ycsb' in the `crud` mode)
The space YCSB must use for benchmark Tarantool: its id in the `box` mode and its name in the `crud` mode
#### 'tarantool.user' (default : not set)
The user to authenticate. YCSB works as `guest` if it isn't set
#### 'tarantool.password' (default : empty)
The password of the user. Put credentials in a private properties file passed via `-P`; the launcher prints command-line arguments.
#### 'tarantool.auth' (default : 'chap-sha1')
The authentication method: `chap-sha1` or `pap-sha256`. It must match the `auth_type` that was set in Tarantool when the password was created. `pap-sha256` sends the password as is, so it needs `tarantool.ssl=true`
#### 'tarantool.connections' (default : 1)
How many connections to open to every host. All YCSB threads share them and take them in turn. Concurrent requests to the same connection are sent in batches, so a few connections are usually faster than one per thread. Try 2 or more if there are many YCSB threads.

Clients sharing a pool in one JVM must use identical `tarantool.*` settings. Lost connections are not restored: if Tarantool restarts, restart YCSB too.

## SSL

Tarantool Community Edition supports SSL since version 3.9, and older versions support it only in the Enterprise Edition. To accept SSL connections, set the transport for the listen address of the instance:

    iproto:
      listen:
        - uri: '127.0.0.1:3301'
          params:
            transport: ssl
            ssl_cert_file: server.crt
            ssl_key_file: server.key

#### 'tarantool.ssl' (default : false)
Whether to use SSL
#### 'tarantool.ssl.ca' (default : the certificates trusted by the JVM)
The file with the CA certificates (PEM) to verify the server certificate
#### 'tarantool.ssl.cert' and 'tarantool.ssl.key' (default : not set)
The client certificate and its key (PEM, PKCS#8). They are necessary if `ssl_ca_file` is set in Tarantool
#### 'tarantool.ssl.verify' (default : true)
Whether to verify the server certificate and that it was issued for the host from `tarantool.host`. Turn it off only in test environments. Both SSL flags accept only `true` or `false`.

In the `crud` mode these settings affect only the connections between YCSB and the routers. Connections inside the cluster are configured in Tarantool.

## Data model

The binding uses `tarantool-core`, the low-level client of [tarantool-java-sdk][tarantool-java-sdk]. A record is a tuple of two fields: `key` (string) and `fields`, a map from YCSB field names to binary values. An update changes only the given fields of the map. In a sharded cluster there is also the `bucket_id` field between them.

**Upgrading from `org.tarantool:connector`:** loading into the old space is not enough. Updates require a named `fields` map. Create a fresh space with the new format (or start the example in a new directory), then run `load` again. Keep the old space until you have verified the new data.

A single update can change at most 4000 fields. For wider records, leave `writeallfields=false`. Field names must be nonempty and cannot contain both single and double quotes.

## Integration tests

From the source root, explicitly select a disposable instance running `tarantool-tree.lua`:

    mvn -pl tarantool -am test -Dtarantool.integration=true -Dtarantool.host=127.0.0.1:3301

For the cluster, add `-Dtarantool.mode=crud` and use `-Dtarantool.host=127.0.0.1:3301,127.0.0.1:3302`. The tests write and delete records under unique keys. Without the integration flag they do not connect to Tarantool.

[tarantool-github]: https://github.com/tarantool/tarantool/
[tarantool-download]: https://www.tarantool.io/en/download/
[tarantool-java-sdk]: https://github.com/tarantool/tarantool-java-sdk
[vshard]: https://github.com/tarantool/vshard
[crud]: https://github.com/tarantool/crud
[tt]: https://github.com/tarantool/tt
