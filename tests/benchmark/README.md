# Benchmark

Measures ePipe's throughput and latency for `hdfs_metadata_log` events on a Hopsworks cluster.

An event's latency is the time from the commit of its `hdfs_metadata_log` row until ePipe deletes
the row, which ePipe does once the bulk request carrying the row's document has succeeded. A search
finds the document after the index's next refresh (`index.refresh_interval`, 1 s for `projects`).
A probe measures that search latency directly.

| File | Runs on | Does |
|------|---------|------|
| `bench.py` | a pod with Python and PyMySQL | writes log rows and times them (`ladder`, `burst`), times rows a HopsFS client writes (`watch`), probes search latency (`probe`, `--probe-every`), copies the `projects` index with N shards (`mkindex`) |
| `CreateFiles.java` | the namenode pod | creates empty files through the HopsFS client with N threads |
| `deploy_bench.py` | the workstation | runs ePipe as the Deployment `epipe-bench`, a copy of the chart's with its own `config.ini` |
| `sample.sh` | the workstation | samples the cgroup CPU and memory counters of ePipe, ndbmtd, mysqld and OpenSearch |
| `resources.py` | the workstation | averages those samples over an experiment's window |
| `sweep.sh` | the workstation | one experiment per ePipe configuration, each on a fresh `epipe-bench` |
| `recovery.sh` | the workstation | writes a backlog while `epipe-bench` is stopped, starts it, and times the drain and the memory peak |

`ladder` and `burst` write rows the way HopsFS writes a file event: `pk1`, `pk2` and `pk3` are
`-1`, `-1` and `'-1'`, and the inode's partition id, parent id and name locate the file. The rows name
real files under `--dir-inode`, so ePipe reads real inodes. `logical_time` carries the milliseconds
since the start of the UTC week, which tells the rows of each write apart.

## Setup

```
export KUBECONFIG=<cluster kubeconfig>
kubectl -n hopsworks scale deploy/epipe-deployment --replicas=0
kubectl -n hopsworks run epipe-bench-py --image=python:3.12-slim --restart=Never --command -- sleep infinity
kubectl -n hopsworks exec epipe-bench-py -- pip install -q pymysql
kubectl -n hopsworks cp bench.py epipe-bench-py:/root/bench.py
```

`/root/my.cnf` in the pod needs a `[client]` section with `host=mysql.service.consul` and a user that
writes `hops.hdfs_metadata_log`; `/root/os.auth` needs `user:password` of an OpenSearch user that
reads and deletes in `projects`. Write both through `kubectl exec -i` from the Secrets.

Files to name, in a dataset with metadata enabled:

```
kubectl -n hopsworks cp CreateFiles.java <namenode pod>:/tmp/CreateFiles.java -c namenode
kubectl -n hopsworks exec deploy/namenode -c namenode -- bash -c \
  'CLASSPATH=$(/srv/hops/hadoop/bin/hadoop classpath) java /tmp/CreateFiles.java /Projects/<p>/<ds>/bench 20000 16 f'
```

## Run

```
./sample.sh samples.jsonl 3 &
python3 deploy_bench.py --set elastic_batch=1000000 --set ewait_time=500 --fs 200,500,5
kubectl -n hopsworks exec epipe-bench-py -- python3 /root/bench.py ladder \
  --dataset <dataset inode> --dir-inode <bench dir inode> --rates 1,100,1000,3000,5000,7000 \
  --probe-every 5 --metrics-url http://<epipe-bench pod IP>:29191/metrics
```

Each `ladder` step offers one rate for `--step-seconds` and reports, for the rows committed after
`--warmup`: the delivered rate, latency percentiles, the backlog and its growth, the drain time once
writes stop, search probe latency and ePipe's own metrics. The ladder stops at the first rate whose
backlog grows by more than 5% of the rate, or 1 row/s, or does not drain within 30 s.

`burst` writes `--burst` rows as fast as one connection can and reports the drain rate. `watch`
times the rows a HopsFS client writes in `--dataset`, from the first poll that sees a row to the first
that does not.

`sweep.sh <configs> <out.jsonl> samples.jsonl` runs one line per configuration,
`<label>|<deploy_bench.py args>|<bench.py args>`, and adds each experiment's resource use.

`recovery.sh <rows> <dataset inode> <dir inode>` stops `epipe-bench`, writes the rows, starts it and
reports the drain time, the drain rate, the pod's memory peak and its restarts.

## Clean up

```
python3 deploy_bench.py --delete
kubectl -n hopsworks scale deploy/epipe-deployment --replicas=1
kubectl -n hopsworks delete pod epipe-bench-py
```
