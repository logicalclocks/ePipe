# ePipe

ePipe is a metadata system for HopsFS that provides replicated-metadata-as-a-service. The key component of ePipe is a databus that both creates a consistent, correctly-ordered change stream from HopsFS and eventually delivers the stream with low latency (sub-second) to external stores and downstream clients. 

Compatibility
=============

| Component | Version |
|-----------|---------|
| RonDB (NDB API, `libndbclient`) | 26.02 |
| HopsFS schema (`hops` database) | 3.4.3.x, from `hops-metadata-dal-impl-ndb-enterprise` |
| Hopsworks schema (`hopsworks` database) | `project`, `dataset` and `ops_log` as in Hopsworks 4 and 5 |
| Hive metastore (`metastore` database), Hive cleaner only | Hopsworks Hive 3 schema, or Hive 4.1 |

File and app provenance are not supported: HopsFS dropped their tables (`hdfs_file_provenance_log`, `hdfs_file_provenance_xattrs_buffer`, `yarn_app_provenance_log`) in schema 3.2.0.14.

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

`reindex = true` rebuilds the same documents: every project, and each indexed dataset whose directory has metadata enabled, with its files.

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
epipe-0.23.0/lib/libndbclient.so.6.1.0
epipe-0.23.0/conf/config.ini.template
```

`bin/epipe` finds `libndbclient` in `../lib`. It needs the system OpenSSL 3 at run time.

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
  libboost-program-options-dev libboost-thread-dev libboost-log-dev rapidjson-dev libssl-dev
```

* CMake 3.16 or higher
* GCC with C++17
* Boost 1.70 or higher
* [RapidJson](http://rapidjson.org/) 1.1.0
* RonDB 26.02, for the NDB API headers and `libndbclient`

Untar RonDB in /usr/local/rondb:
```
cd /usr/local
wget https://repo.hops.works/master/rondb-26.02.18-linux-glibc2.28-x86_64.tar.gz
tar xzf rondb-26.02.18-linux-glibc2.28-x86_64.tar.gz
mv rondb-26.02.18-linux-glibc2.28-x86_64 rondb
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

ePipe takes one API node slot in the RonDB cluster.

How To Test
============

`tests/integration/run.sh` runs ePipe against a local RonDB cluster; see [tests/integration/README.md](tests/integration/README.md).
