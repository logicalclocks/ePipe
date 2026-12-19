# Integration tests

`run.sh` starts a single-node RonDB cluster from a release tarball, loads the
schemas ePipe reads, and runs ePipe against them. An HTTP stub stands in for
the OpenSearch bulk API and records what ePipe sends.

| Scenario | Checks |
|----------|--------|
| `fs` | `ops_log` project and dataset docs; `hdfs_metadata_log` add, xattr add, update and delete; startup recovery of a log row written while ePipe was down; Latin-1 file names; binary xattr values; no docs for the training datasets, the feature store or a feature group file; `ops_log` rows of a deleted dataset and project; a file moved out of the training datasets indexed in full; configured as in a pod, with OpenSearch by host name, the password from `EPIPE_PASSWORD` and the log on stdout |
| `reindex` | `reindex = true` indexes the project, the dataset with metadata enabled, its files and xattrs, and skips the training datasets, the feature store, a dataset with metadata off and a dataset row without a directory |
| `fallback` | inode lookups by id fall back to `inode_idx` when `inode_id_unique` is missing |
| `backlog` | with room for 40 rows, 630 rows written while ePipe was down and then one transaction of 270 rows are read from the log in passes, each change of 300 files indexed once and in order, over 4 request lanes |
| `lost` | a 10,050-row transaction overfills a 1 MB event buffer and RonDB drops the events of the single-row changes that follow it; ePipe subscribes again, reads those rows from the log and indexes each of the 10,100 changes once |
| `restart` | the data node is killed and started again while ePipe runs; ePipe sees the cluster failure, reconnects, subscribes again and indexes a change written after the restart |
| `hive3` | the Hive cleaner removes the rows a dropped table leaves behind in the Hopsworks Hive 3 metastore schema |
| `hive4` | the Hive cleaner runs against a Hive 4 metastore and keeps running when Hive drops its own rows |

## Inputs

| Variable | Value |
|----------|-------|
| `RONDB_DIR` | an extracted RonDB release, e.g. `rondb-26.02.18-linux-glibc2.28-x86_64` from `https://repo.hops.works/master/` |
| `HOPS_SCHEMA_DIR` | `schema/` of `hops-metadata-dal-impl-ndb-enterprise` |
| `HOPSWORKS_DDL` | `docker/migration/sql/ddl/V4.0.0__initial_tables.sql` of `hopsworks-ee` |
| `HIVE4_SCHEMA` | optional: `standalone-metastore/metastore-server/src/main/sql/mysql/hive-schema-4.1.0.mysql.sql` of the Hopsworks Hive fork |
| `HIVE3_SCHEMA` | optional: `standalone-metastore/src/main/sql/mysql/hive-schema-3.0.0.14.mysql.sql` from its `branch-3.0.0.14` |
| `EPIPE` | the binary, default `build/ePipe` |
| `WORK` | scratch directory, default `tests/integration/work` |
| `PORT` | first of four consecutive ports, default 41186 |

## Run

```
RONDB_DIR=/opt/rondb-26.02.18-linux-glibc2.28-x86_64 \
HOPS_SCHEMA_DIR=../hops-metadata-dal-impl-ndb-enterprise/schema \
HOPSWORKS_DDL=../hopsworks-ee/docker/migration/sql/ddl/V4.0.0__initial_tables.sql \
HIVE4_SCHEMA=/tmp/hive-schema-4.1.0.mysql.sql \
HIVE3_SCHEMA=/tmp/hive-schema-3.0.0.14.mysql.sql \
tests/integration/run.sh
```

```
== Scenario fs: hdfs_metadata_log and ops_log
PASS ops_log consumed
...
== ALL PASSED
```

The cluster needs about 1.5 GB of memory and is shut down on exit.
