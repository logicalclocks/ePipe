# Integration tests

`run.sh` tests one instance of ePipe, `lease.sh` several that take over from each other, and `events.sh` the service that publishes file events. `run.sh` starts a single-node RonDB cluster from a release tarball, loads the
schemas ePipe reads, and runs ePipe against them. An HTTP stub stands in for
OpenSearch: it records the bulk requests ePipe sends and keeps the index and its mapping's `_meta`.

| Scenario | Checks |
|----------|--------|
| `fs` | an index marked with the HopsFS block pool in RonDB and current documents kept; `ops_log` project and dataset docs; `hdfs_metadata_log` add, xattr add, update and delete; startup recovery of a log row written while ePipe was down; Latin-1 file names; binary xattr values; no docs for the training datasets, the feature store or a feature group file; `ops_log` rows of a deleted dataset and project; a file moved out of the training datasets indexed in full; configured as in a pod, with OpenSearch by host name, the password from `EPIPE_PASSWORD` and the log on stdout, and with `hivecleaner`, an option ePipe no longer has |
| `reindex` | with another HopsFS block pool in RonDB, ePipe exits; with `reindex = true` it deletes and recreates the index, indexes the project, the dataset with metadata enabled, its files and xattrs, skips the training datasets, the feature store, a dataset with metadata off and a dataset row without a directory, and marks the index with the new block pool; started again with `reindex = true`, it does not rebuild, also when a proxy answers its first request with a 404 of its own |
| `upgrade` | an index marked with the file system but no document version, as the previous ePipe left it, rebuilt without `reindex = true` and marked with documents 6; so is one with the UUID of another index in its mark; the index created with `modification_time`, `extension`, `is_dir`, `top_dir`, `hidden`, `tags` and `name.sort`; a file's documents carry its modification time (0 for NULL), extension and `is_dir`, a directory's no extension; a folder with a dot name and all in it are marked `hidden`; a missing index rebuilt from what RonDB holds, and again when it is deleted during the rebuild |
| `added` | the `ops_log` Add of a dataset with metadata on that already holds files indexes those files and folders, a subfolder's included, each with the directory right below the dataset that holds it (`top_dir`); a file or folder with a dot name, and what such a folder holds, is marked `hidden`; a file added later two directories down gets its `top_dir` and `hidden` by walking up; the Add of one with metadata off indexes none; after a directory is renamed, for which HopsFS logs one row, all below it is indexed with the new `top_dir`, and is no longer `hidden` when the new name has no dot; a changed dataset description replaces the cached one |
| `tags` | a dataset walk writes a file's tags to the nested `tags` field, a per-schema `tag.<schema>` envelope over the legacy `tags` entry of the same schema, a malformed one left out, and keeps tags out of `xattr`; a tag added outside Hopsworks keeps its siblings, and a removed per-schema tag falls back to the legacy entry HopsFS still holds |
| `moves` | a log row with the old name of a renamed file writes the file as it is; a row of a file that has left the dataset writes nothing; a folder that leaves a dataset and comes back under another folder gives its files their new `top_dir`; an xattr outside the user namespace is left out; the row of a directory's rename stays until OpenSearch has the directory, and is read again after ePipe is killed |
| `faults` | a document OpenSearch rejects is logged, counted in `epipe_fs_rejected_documents_total` and left out, and indexing goes on; a request answered 429, or with a 429 for one document, or 503, or a 400 that is not OpenSearch's, or one for a closed index is sent again; one answered 413 is sent in halves; an xattr value that is not UTF-8 is sent with replacement characters; a value with a zero byte is sent whole; the name of a removed xattr is a script parameter; a file name with characters of Windows-1252 outside ISO 8859-1 is indexed; `epipe_fs_num_processed_events` is 0 before the first event |
| `fallback` | inode lookups by id fall back to `inode_idx` when `inode_id_unique` is missing |
| `backlog` | with room for 40 rows, 630 rows written while ePipe was down and then one transaction of 270 rows are read from the log in passes, each change of 300 files indexed once and in order, over 4 request lanes, with a second OpenSearch address that answers every request with 503 |
| `missed` | a folder leaves a dataset and comes back elsewhere in one transaction ePipe has no room for; its file, whose rows the log gives many passes before the folder's, gets its new `top_dir` |
| `nothing` | 20,000 rows with nothing to send to OpenSearch are deleted from the log, with RonDB limited to 12,000 changes in one transaction |
| `replaced` | the log table is replaced by a copying `ALTER TABLE` while ePipe follows it; ePipe exits, and follows the new table when it starts again |
| `lost` | a 10,050-row transaction overfills a 1 MB event buffer and RonDB drops the events of the single-row changes that follow it; ePipe subscribes again, reads those rows from the log and indexes each of the 10,100 changes once |
| `restart` | the data node is killed and started again while ePipe runs; ePipe sees the cluster failure, reconnects, subscribes again and indexes a change written after the restart |
| `initial` | after a native backup, the data node is initially restarted while ePipe runs; ePipe sees its event gone and exits; at start it waits while RonDB holds no lease table, and exits while RonDB holds no file system; after `ndb_restore` of the backup it carries on and indexes a new change |

`lease.sh` starts a cluster of its own, with instances `a` and `b`, while one of 100 files changes every few ms. After each
scenario the last document of each file is the current one, and no instance has sent anything after another took over.

| Scenario | Checks |
|----------|--------|
| `one` | a single instance is active at once; it gives the lease back on SIGTERM; a new one is active at once after that, and one that restarts under its name after SIGKILL |
| `two` | a second instance stands by, and is active right after SIGTERM to the first |
| `killed` | the other instance takes over within 15 s after SIGKILL |
| `restart` | an instance back 9 s after SIGKILL keeps the lease |
| `frozen` | an instance stopped with SIGSTOP while it waits for OpenSearch gets its answer after another took over: it exits and leaves the log row to the new holder |
| `locked` | a RonDB client that is frozen while it holds a lock on the lease does not hold up a takeover |
| `rebuild` | an instance killed while it rebuilds the index: the other rebuilds it and marks it as complete |
| `rondb` | all data nodes killed: no instance is active, and one is once they are back |

`lease.sh 1` runs the first five scenarios and `lease.sh 2` the others, each in under two minutes, so both can run at once with
a `WORK` and `PORT` each.

`events.sh` starts a cluster of its own and a Kafka broker in docker (`apache/kafka:4.1.0`, on the host's network), writes to
`hdfs_event_log` as HopsFS does, and reads the topics with Kafka's console consumer. The scenarios in which files change
all the time check that each change has its event and that the first copies of a file's events are in order.

| Scenario | Checks |
|----------|--------|
| `types` | every kind of change, with the rules it matches; a move within a dataset, into another project, and from and to a place without events; a directory above a rule's; a Latin-1 name; rows without a rule |
| `rule` | a change after its rule is stored is published, one after the rule is gone is not |
| `overflow` | every partition of the topic gets one; one of a dataset without rules is dropped |
| `refused` | a deleted topic does not hold up another, is not created again by ePipe, and its readers get an overflow once it is back |
| `kafka` | the broker is paused for 20 s: the rows wait, and nothing is missing or out of order after it |
| `takeover` | the active instance is killed, and the next one stopped |
| `handover` | an instance that is stopped waits for Kafka's answers: no event comes twice |
| `frozen` | an instance stopped with SIGSTOP exits when it wakes up after another took over |
| `rondb` | all data nodes killed: the active instance exits, and an overflow goes to every partition of both topics |
| `shared` | two pods with a process for each service: `events` moves to the second one and stays there, and comes back when that pod is gone |

`events.sh 1` runs the first five and `events.sh 2` the others. `events.sh 3` starts a cluster with three data nodes that
hold the same data, and checks that each change has its event, which can be late:

| Scenario | Checks |
|----------|--------|
| `killed` | one data node is killed |
| `stopped` | another one is stopped while the first is down. RonDB 26.10.3 loses changes then |
| `back` | both start again |
| `rolling` | the three are stopped and started one after the other |

## Inputs

| Variable | Value |
|----------|-------|
| `RONDB_DIR` | an extracted RonDB release, e.g. `rondb-26.10.3-linux-glibc2.28-x86_64` from `https://repo.hops.works/master/` |
| `HOPS_SCHEMA_DIR` | `schema/` of `hops-metadata-dal-impl-ndb-enterprise` |
| `HOPSWORKS_DDL` | `docker/migration/sql/ddl/V4.0.0__initial_tables.sql` of `hopsworks-ee`; `V*_file_events.sql` next to it adds the lease and the event rules |
| `EPIPE` | the binary, default `build/ePipe` |
| `WORK` | scratch directory, default `tests/integration/work` |
| `KAFKA_LIB_DIR` | the directory of `librdkafka.so.1`, when it is not installed |
| `PORT` | first of twelve consecutive ports, default 41186, 42186 for `lease.sh` and 43186 for `events.sh` |

## Run

```
RONDB_DIR=/opt/rondb-26.10.3-linux-glibc2.28-x86_64 \
HOPS_SCHEMA_DIR=../hops-metadata-dal-impl-ndb-enterprise/schema \
HOPSWORKS_DDL=../hopsworks-ee/docker/migration/sql/ddl/V4.0.0__initial_tables.sql \
tests/integration/run.sh
```

```
== Scenario fs: hdfs_metadata_log and ops_log
PASS ops_log consumed
...
== ALL PASSED
```

The cluster needs about 1.5 GB of memory and is shut down on exit.
