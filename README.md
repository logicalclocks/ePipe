# ePipe

ePipe is a metadata system for HopsFS that provides replicated-metadata-as-a-service. The key component of ePipe is a databus that both creates a consistent, correctly-ordered change stream from HopsFS and eventually delivers the stream with low latency (sub-second) to external stores and downstream clients. 

Compatibility
=============

| Component | Version |
|-----------|---------|
| RonDB (NDB API, `librondbclient`) | 26.10 |
| HopsFS schema (`hops` database) | 3.4.3.x, from `hops-metadata-dal-impl-ndb-enterprise` |
| Hopsworks schema (`hopsworks` database) | `project`, `dataset` and `ops_log` as in Hopsworks 4 and 5, `epipe_lease` and `fs_event_rule` as in Hopsworks 5.4 |
| Kafka, for file events | 3 or 4, through `librdkafka` 2.3 |

File and app provenance are not supported: HopsFS dropped their tables (`hdfs_file_provenance_log`, `hdfs_file_provenance_xattrs_buffer`, `yarn_app_provenance_log`) in schema 3.2.0.14.

Services
========

A process of ePipe does the work of one service, which `service` names:

| `service` | Reads | Writes to |
|-----------|-------|-----------|
| `search` (default) | `hdfs_metadata_log`, `ops_log` | OpenSearch, for search in Hopsworks |
| `events` | `hdfs_event_log` | Kafka, for programs that follow the changes of files |

The next sections are about `search`, and [File events](#file-events) about `events`. Both follow their log tables in the same way (see [Delivery](#delivery)) and can run as [several instances](#several-instances).

What is indexed
===============

ePipe writes to the `projects` index:

| Document | Source |
|----------|--------|
| a project | `ops_log` |
| a dataset | `ops_log`, which Hopsworks writes only for searchable datasets |
| a file or directory, with its extended attributes | `hdfs_metadata_log`, which HopsFS writes only under a dataset directory with metadata enabled |

Only a project's own datasets are indexed: a dataset directly under `/Projects/<project>`, of type `DATASET` in the `dataset` table. Not indexed, even with metadata enabled:

| Dataset | Holds |
|---------|-------|
| `<project>_featurestore.db` in the Hive warehouse (`dstype` FEATURESTORE) | feature group files |
| `<project>_Training_Datasets` | training dataset files |
| a project's Hive database (`dstype` HIVEDB) | Hive table files |

For an event in a dataset that is not indexed, ePipe deletes the document with the event's inode id, which also removes a document an older ePipe wrote for it. A file moved into an indexed dataset is written in full.

A rebuild of the index (see below) writes the same documents: every project, and each indexed dataset whose directory has metadata enabled, with its files.

Delivery
========

`hdfs_metadata_log` and `ops_log` are ePipe's queue: a row stays until the bulk request with its document has succeeded, then ePipe deletes it. Events from RonDB are a fast path to those rows. Whenever events may have been missed, or there is no room for them, ePipe reads the log table instead, from its `logical_time` (or `id`) index, then follows events again. It does so:

| When | Why |
|------|-----|
| at start | rows written while ePipe was down |
| RonDB reports an epoch as inconsistent, or a data node failed | events may be lost |
| ePipe's event buffer passes `eventbuffer_max_mb` | RonDB drops events; ePipe subscribes again on a new event buffer |
| no epoch has come for 60 s, which otherwise happens ten times a second | RonDB's client waits for an epoch that a data node did not send in full before it stopped; ePipe subscribes again |
| the table has a row of an earlier epoch that never came as an event, for which ePipe looks every 60 s | RonDB does not report every event it loses, as when a data node of several stops; `epipe_fs_missed_events_total` counts these rows |
| RonDB failed as a whole | ePipe waits, reconnects and subscribes again, unless RonDB was initially restarted (see below) |
| `max_pending_events` rows are already in the pipeline | memory stays bounded; the rest wait in the table |

The hand-over between the table and events is cut at a global checkpoint (GCI): rows of earlier GCIs come from the table, events of later ones are held and passed on after it, so a file's changes reach OpenSearch in the order HopsFS logged them. Only a row whose event RonDB lost comes after newer rows of its file. ePipe writes a document from what RonDB holds of the file when it handles the row, so a late row does not bring back what has changed since. Delivery is at least once: a change whose document was sent but whose log row was not yet deleted when ePipe stopped is sent again.

`elastic_concurrency` bulk requests are in flight at once. A document's events always take the same request lane, so its requests go one after another.

While RonDB is unavailable, reads, log deletions and subscriptions wait and retry; while OpenSearch is, or answers 401, 403, 429 or 5xx, or the index is closed, or something in between answers 400, bulk requests do, each attempt at the next address of `elastic_addr` when the answer to the request was a 404, 429 or 5xx. When OpenSearch answers 401 more than ten minutes after it first did, and accepted no request of that lane in between, ePipe exits, to start with the current password. It also exits when a log table it follows is dropped, as when a schema change replaces it, and follows the new one when it starts again. A document that OpenSearch rejects for what it holds, such as an xattr whose value does not fit the type another file gave that field, is logged, counted in `epipe_fs_rejected_documents_total` and left out of the index.

HopsFS logs the rename of a directory within a dataset for the directory alone. ePipe then indexes all below it again, and deletes the log row of the rename once OpenSearch has the directory and all below it.

A document is written from what RonDB holds when the row is read, whatever the row says: a file renamed since is written under its new name, and one that has left the dataset since is left to the rows HopsFS logged for that.

What is left out of the index, or stays in it:

* An xattr value over 64 KB is indexed empty. A JSON value nested more than 16 levels deep is indexed as text.
* Files still being written are skipped by a walk and a rebuild; HopsFS logs them when they are closed.
* HopsFS logs nothing for a file that a rename with overwrite replaces, nor for a file deleted while it is written, so the document of such a file stays until the index is rebuilt. Hopsworks leaves it out of what a search returns, as its file is gone, but counts it.
* `xattr` is mapped dynamically in one index for all projects. OpenSearch rejects a document whose xattr gives a field another type than an earlier document did, or adds a field past the index's field limit.
* After all data nodes of RonDB failed at once, RonDB restarts from its last global checkpoint, up to a few seconds before the failure. Changes ePipe indexed after that checkpoint are then in the index and not in RonDB. To rebuild the index, delete it and restart ePipe.

A walk and a rebuild read the files of one directory into memory at once, about 300 bytes each: raise the memory limit of ePipe for directories of millions of files.

| Setting | Default | |
|---------|---------|--|
| `elastic_batch` | 5000 | bytes of JSON per bulk request |
| `ewait_time` | 5000 | ms a lane waits for `elastic_batch` bytes before it sends |
| `elastic_concurrency` | 4 | bulk requests in flight |
| `max_pending_events` | 100000 | log rows held in memory |
| `eventbuffer_max_mb` | 128 | MB of RonDB event buffer per tailed table |

Several instances
=================

One instance at a time does the work. Any number can run: the others stand by, and one of them takes over when the active one stops. A single instance works the same way, without anybody to take over from it.

The rows `search` and `events` of `hopsworks.epipe_lease` say which instance is active for each service. Its holder raises `beat` all the time. An instance that sees it stand still takes the lease and raises `term`. Each instance times the others with its own clock, so the clocks need not agree.

| | |
|---|---|
| Renewal | every 2 s; one that fails is tried again at once |
| No confirmed renewal for 8 s | the active instance sends nothing until it has renewed the lease |
| No change of the row for 12 s | an instance that stands by takes over |
| SIGTERM | the active instance waits up to 5 s for the answers to what it has sent, then gives the lease to the instance that is ready, or to whoever comes when none is |
| Restart under the same name | takes the lease at once |
| Another instance has the lease | the former holder exits |

A pod that runs a process for each service is one instance, with one name. When it is active for both services, another one stands by for `events` and 5 minutes (`balance_time`) have passed, it gives `events` to that one: with two pods, each does the work of one service and stands by for the other.

A former holder does no harm when it wakes up: the lease is checked before each request to OpenSearch and in each transaction that deletes log rows. The row it was working on is still in the log, so the new holder handles it.

Instances are told apart by `instance`, by default the host's name, which is the pod's name in Kubernetes. A name has 1 to 253 printable ASCII characters and no spaces. No two running instances may share one. An instance that stands by serves its metrics, follows no logs and sends nothing to OpenSearch. `epipe_active{service="search"}` is 1 on the active instance, and `epipe_candidate_ready{service="search"}` is 1 there while another is ready to take over.

`epipe_lease` and its rows come from Hopsworks' database migration. ePipe waits while they are missing.

File events
===========

HopsFS writes a row to `hdfs_event_log`, in the transaction of the change, for each change below a directory with file events on. ePipe publishes it to the topics of the rules in `hopsworks.fs_event_rule` that cover it, and deletes it once Kafka has all of its events. A row that no rule covers is deleted without an event.

A rule covers a directory of a dataset with all below it, for some types of events, and with a suffix only the files whose name ends with that. The value of a record is an event, and its key the file's inode:

```json
{"version":1,"id":"28113-3","type":"created","project":"demo","dataset":"Resources","time":"2026-12-30T09:32:55.120Z","path":"/Projects/demo/Resources/invoices/a.pdf","is_dir":false,"size":48213,"inode":28113,"sequence":3,"user":"demo__meb10000","rules":["new-invoices"]}
```

| `type` | When |
|--------|------|
| `created` | a new file is closed, or a directory made |
| `modified` | an append, truncate or concat is complete |
| `deleted` | also for each file below a deleted directory, and for a file that another one replaces |
| `moved_from`, `moved_to` | a pair for one move, with `new_path` and `old_path` when the file stays in its dataset. A moved directory is one pair, which rules with any suffix receive |
| `attributes` | the owner, group or permissions changed |
| `tagged` | an extended attribute changed |
| `overflow` | changes in the dataset were left out, and its directories have to be listed again |

`user` is missing when HopsFS made the change by itself.

* The events of a file go to one partition, in the order of its changes. Kafka acknowledges each on all in-sync replicas.
* Delivery is at least once. After a takeover or a restart, events that were on their way come again, with the same `id`. The first copy of each event is in order, save for one that RonDB did not deliver to ePipe: it comes up to some minutes late, after newer events of its `inode`, with its lower `sequence`. So a consumer skips the events whose `id` it has seen lately, not those with a `sequence` below the last one, and takes an event with a lower `sequence` as news of the past.
* While Kafka is away, rows wait in the log. Past `dfs.namenode.file-events.max-waiting` rows HopsFS leaves changes out and notes an overflow for their dataset, as a row with inode 0. ePipe sends an `overflow` for it to every partition of the dataset's topics. A consumer that receives one forgets the sequence numbers it has seen.
* When Kafka refuses an event for good, as for a topic that was deleted, ePipe notes an overflow in its place. It tries to send that one every 10 s, for as long as the dataset has a rule. The events of other topics go on.
* When all data nodes of RonDB were away at once, the last changes may be lost, and HopsFS may give the same sequence numbers again. ePipe notes an overflow for every dataset with rules, and exits to start again with an empty memory. After a restore from a backup, or when ePipe was down as well, this does the same:

```sql
INSERT INTO hops.hdfs_event_log (dataset_id, inode_id, logical_time, operation, path, is_dir, size, event_time)
SELECT DISTINCT dataset_inode_id, 0, 0, 6, '', 0, 0, UNIX_TIMESTAMP() * 1000 FROM hopsworks.fs_event_rule
ON DUPLICATE KEY UPDATE size = 0;
```

| Setting | |
|---------|--|
| `kafka_brokers` | `host:port` of the brokers, comma separated |
| `kafka_check_hostname` | Whether a broker's certificate has to name the host that ePipe connects to, by default true |
| `kafka_ca_path` | PEM file with the CA certificates of the brokers; without it there is no TLS |
| `kafka_cert_path`, `kafka_key_path` | PEM files with ePipe's certificate and key. Its principal needs to write to the topics, with `IdempotentWrite` |

| Metric | |
|--------|--|
| `epipe_events_pending_log_rows` | rows in memory |
| `epipe_events_oldest_pending_seconds` | the age of the oldest of them |
| `epipe_events_published_total`, `epipe_events_refused_total` | events that Kafka has taken, and refused |
| `epipe_events_overflows_total`, `epipe_events_overflows_waiting` | overflows sent, and still to be sent |
| `epipe_events_following_log` | 1 while ePipe follows the log's events |
| `epipe_events_missed_total` | rows that ePipe found in the log because RonDB never delivered their events |

The index and the file system
=============================

The `_meta` of the `projects` index mapping records the HopsFS file system the index was built from, `epipe.hopsfs_block_pool`: the block pool id HopsFS created when it was formatted, which it keeps in `hdfs_variables`. The id stays with HopsFS's metadata through upgrades, backups and restores; a new file system has a new one. It also records `epipe.documents`, the version of the documents ePipe writes, now 6. Since 6 inode documents carry `hidden`, true for a file or folder whose name, or that of a folder that holds it within the dataset, starts with a dot; since 5 `dataset_id` is the inode id of the dataset's directory in every document, the dataset's own included, and `xattr` holds only xattrs of HopsFS's user namespace; since 4 documents carry the nested `tags`; since 3 inode documents carry `modification_time` (epoch ms), `extension` (lower case, empty for a directory or a name without one), `is_dir`, `name.sort` for sorting by name, and `top_dir`, the name of the directory right below the dataset that holds the file (empty for a file in the dataset's root). In a project's Users dataset `top_dir` names the member whose home folder holds the file, which is what Hopsworks search restricts on. At start, before it follows the logs, ePipe compares them:

| RonDB holds | The index was built from | ePipe |
|-------------|--------------------------|-------|
| a file system | the same one, documents of this version | carries on |
| a file system | the same one, documents of another version | rebuilds the index |
| a file system | nothing recorded: a missing index, or one an older ePipe built | rebuilds the index |
| a file system | another one | exits; with `reindex = true`, rebuilds the index |
| no file system yet | nothing recorded | waits for HopsFS to be formatted |
| no file system | a file system | exits; with `reindex = true`, waits for HopsFS to be formatted and rebuilds the index |

While RonDB has no `epipe_lease` either, as right after an initial restart, ePipe waits for that table first.

A rebuild deletes the index, creates it again from its template and the fields ePipe writes, writes its documents from RonDB, records the file system, the version and the index's own UUID, and then follows the logs. A mark with the UUID of another index does not count, so an instance that lost its lease during a rebuild cannot mark the index of its successor as complete. While it runs, `epipe.rebuild` in the `_meta` identifies it; when the index has lost that at the end, because it was deleted meanwhile, ePipe rebuilds it again. The index holds nothing RonDB does not, so a rebuild from the same file system loses nothing; search results are incomplete while it runs. `reindex = true` can stay set: an index built from the file system that RonDB holds is not rebuilt. To rebuild one anyway, delete the index and restart ePipe.

An initial restart of RonDB loses its data, and with it the events ePipe defined. A cluster failure otherwise keeps them, so when ePipe subscribes again after one and finds its event gone, it exits. Then either:

* restore RonDB from a backup. The file system comes back with it, and ePipe carries on when it starts again, including with the log rows the backup held. The index then differs from RonDB by the changes made after the backup, until it is rebuilt: delete the `projects` index and restart ePipe.
* or start ePipe with `reindex = true` (`EPIPE_REINDEX=true`; `epipe.config.reindex` in the Hopsworks Helm chart) to rebuild the index from what RonDB holds.

On the index, ePipe's OpenSearch user needs `write` and `create_index` for documents and the `_meta`, `indices:admin/get` to read the `_meta` and the UUID, and `indices:admin/delete` to rebuild it.

How To build
============

Using Docker
------------

```
git clone https://github.com/logicalclocks/ePipe.git
cd ePipe
./docker-build.sh
```

The script builds the image _epipe_build_ubuntu_24.04_ from the `build-env` stage of the _Dockerfile_, tagged with the ePipe version, and builds ePipe in it. The result is _builds/epipe-&lt;version&gt;.tar.gz_:

```
epipe-0.23.0/bin/epipe
epipe-0.23.0/lib/librondbclient.so.7.0.0
epipe-0.23.0/conf/config.ini.template
```

`bin/epipe` finds `librondbclient` in `../lib`. It needs the system OpenSSL 3 and librdkafka at run time.

**Interactive mode**

```
cd ePipe
docker run --rm -v "$PWD":/usr/epipe:z -w /usr/epipe -it epipe_build_ubuntu_24.04:0.23.0
epipe@24d10f5aacc3:/usr/epipe$ ./build.sh
```

Container image
---------------

```
docker build -t epipe:0.23.0 .
```

The image runs `/epipe/bin/epipe -c /epipe/conf/config.ini` as uid 1000; mount the configuration there. The Hopsworks Helm chart deploys it as the `epipe` subchart.

Manual Setup
------------
**Software Required**

On Ubuntu 24.04:

```
apt-get install build-essential cmake libboost-system-dev libboost-date-time-dev \
  libboost-program-options-dev libboost-thread-dev libboost-log-dev rapidjson-dev libssl-dev librdkafka-dev
```

* CMake 3.16 or higher
* GCC with C++17
* Boost 1.70 or higher
* [RapidJson](http://rapidjson.org/) 1.1.0
* librdkafka 1.9 or higher
* RonDB 26.10, for the NDB API headers and `librondbclient`

Untar RonDB in /usr/local/rondb:
```
cd /usr/local
wget https://repo.hops.works/master/rondb-26.10.3-linux-glibc2.28-x86_64.tar.gz
tar xzf rondb-26.10.3-linux-glibc2.28-x86_64.tar.gz
mv rondb-26.10.3-linux-glibc2.28-x86_64 rondb
```

Build ePipe; pass `-DNDB_DIR=<dir>` to cmake for RonDB elsewhere.
```
git clone https://github.com/logicalclocks/ePipe.git
cd ePipe
mkdir build
cd build
cmake ..
make
```

How To Run
============

To run ePipe, you need to create a config.ini file, you can copy the config.ini.template and then update the configuration accordingly, then run ePipe.

```
cp config.ini.template config.ini
./ePipe -c config.ini
```

A description of the allowed configuration parameters can be found in the config.ini.template file as well as when running the description (-d | --desc) switch on ePipe.
```
./ePipe -d
```

Each process of ePipe takes one API node slot in the RonDB cluster.

How To Test
============

`tests/integration/run.sh` runs ePipe, `tests/integration/lease.sh` several instances of it, and `tests/integration/events.sh` the service that publishes file events, against a local RonDB cluster; see [tests/integration/README.md](tests/integration/README.md).
