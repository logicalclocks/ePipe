#!/usr/bin/env python3
"""Runs ePipe as the Deployment epipe-bench, a copy of the chart's epipe-deployment with its own
config.ini, so a benchmark can change ePipe's settings without editing objects Helm owns.
Scale the chart's Deployment to 0 first: two ePipes would both index every event.

  deploy_bench.py [--fs WAIT_MS,BATCH,READERS] [--set key=value ...] [--cpu 1] [--memory 1Gi]
  deploy_bench.py --delete

KUBECONFIG selects the cluster. Prints the pod's name and metrics URL as JSON.
"""
import argparse
import json
import re
import subprocess
import sys

NS = "hopsworks"
SOURCE = "epipe-deployment"
NAME = "epipe-bench"


def kubectl(*args, stdin=None):
    return subprocess.run(["kubectl", "-n", NS, *args], input=stdin, capture_output=True, text=True, check=True).stdout


def config_ini(fs, settings):
    ini = json.loads(kubectl("get", "configmap", SOURCE + "-config", "-o", "json"))["data"]["config.ini"]
    lines = [l for l in ini.splitlines() if not (fs and l.startswith("fs_mutations_tu"))]
    for key, value in settings.items():
        pattern = re.compile(r"^%s\s*=.*$" % re.escape(key))
        if any(pattern.match(l) for l in lines):
            lines = [pattern.sub("%s = %s" % (key, value), l) for l in lines]
        else:
            lines.append("%s = %s" % (key, value))
    if fs:
        lines += ["fs_mutations_tu = %s" % v for v in fs.split(",")]
    return "\n".join(lines) + "\n"


def deployment(cpu, memory, node, password_secret, image):
    src = json.loads(kubectl("get", "deployment", SOURCE, "-o", "json"))
    template = src["spec"]["template"]
    template["metadata"] = {"labels": {**template["metadata"]["labels"], "app": NAME}}
    spec = template["spec"]
    for volume in spec["volumes"]:
        if volume.get("configMap", {}).get("name") == SOURCE + "-config":
            volume["configMap"]["name"] = NAME + "-config"
    container = next(c for c in spec["containers"] if c["name"] == "epipe")
    container["resources"] = {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": cpu, "memory": memory}}
    if image:
        container["image"] = image
    if password_secret:
        name, key = password_secret.split(":")
        container["env"] = [{"name": "EPIPE_PASSWORD", "valueFrom": {"secretKeyRef": {"name": name, "key": key}}}]
    spec["terminationGracePeriodSeconds"] = 5
    if node:
        spec["nodeName"] = node
    return {"apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": NAME, "namespace": NS, "labels": {"app": NAME}},
            "spec": {"replicas": 1, "strategy": {"type": "Recreate"},
                     "selector": {"matchLabels": {"app": NAME}}, "template": template}}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", default="", help="fs_mutations_tu: wait ms, batch size, readers")
    ap.add_argument("--set", action="append", default=[], help="config.ini key=value")
    ap.add_argument("--cpu", default="1")
    ap.add_argument("--memory", default="1Gi")
    ap.add_argument("--node", default="", help="pin the pod to this node, so runs share one placement")
    ap.add_argument("--password-secret", default="",
                    help="SECRET:KEY for EPIPE_PASSWORD, for a user other than the chart's (set username too)")
    ap.add_argument("--image", default="", help="ePipe image; empty keeps the chart Deployment's")
    ap.add_argument("--delete", action="store_true")
    a = ap.parse_args()

    if a.delete:
        kubectl("delete", "deployment", NAME, "--ignore-not-found")
        kubectl("delete", "configmap", NAME + "-config", "--ignore-not-found")
        return

    settings = dict(s.split("=", 1) for s in a.set)
    configmap = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": NAME + "-config", "namespace": NS},
                 "data": {"config.ini": config_ini(a.fs, settings)}}
    kubectl("apply", "-f", "-", stdin=json.dumps(configmap))
    kubectl("apply", "-f", "-", stdin=json.dumps(deployment(a.cpu, a.memory, a.node, a.password_secret, a.image)))
    # The pod reads config.ini at start; a changed ConfigMap alone leaves the running pod as it was.
    kubectl("rollout", "restart", "deployment", NAME)
    kubectl("rollout", "status", "deployment", NAME, "--timeout=300s")
    pods = json.loads(kubectl("get", "pods", "-l", "app=" + NAME, "-o", "json"))["items"]
    running = [p for p in pods if p["status"].get("phase") == "Running" and not p["metadata"].get("deletionTimestamp")]
    if len(running) != 1:
        sys.exit("expected one running %s pod, found %d" % (NAME, len(running)))
    pod = running[0]
    print(json.dumps({"pod": pod["metadata"]["name"], "metrics_url": "http://%s:29191/metrics" % pod["status"]["podIP"],
                      "config": settings, "fs": a.fs, "cpu": a.cpu, "memory": a.memory, "image": a.image}))


if __name__ == "__main__":
    main()
