#!/usr/bin/env bash
# Starts or stops the hfs that the failure tests talk to, with the Cassandra
# backend, its contact points the three nodes' own addresses.
#
#   start-hfs.sh start    start it and wait until GET /metadata answers 200
#   start-hfs.sh stop     stop it and keep its log
#
# Two modes (FT_HFS_MODE):
#   container  [default] the hfs binary in a container on the cluster's
#              network, its port published on 127.0.0.1. Needed wherever the
#              host has no route to the nodes' addresses: rootless Docker (the
#              CI runners, ADR-sam-michaels-0004) and Docker Desktop. The image
#              is the cluster's own Cassandra image (Debian 13, glibc 2.41),
#              as .github/scripts/cassandra-three-node/run-tests.sh uses for
#              the test binaries, so a binary built on Debian 13 runs in it.
#   host       the binary on the host itself, for OrbStack and rootful Docker
#              on Linux, which route the nodes' addresses (docker/cassandra/
#              README.md, "Run"). The only mode for a macOS binary.
#
# Settings (defaults in brackets):
#   FT_HFS_BIN [target/debug/hfs]   built with: cargo build -p helios-hfs --bin hfs --features cassandra
#   FT_HFS_PORT [29645]             host port; HFS_URL is http://127.0.0.1:FT_HFS_PORT
#   FT_PROJECT, FT_SUBNET_PREFIX    the cluster (THREE_NODE_PROJECT and
#                                   CASSANDRA_CLUSTER_SUBNET_PREFIX in CI)
#   FT_HFS_IMAGE                    the container's image [the cluster node's]
#   FT_CONTACT_POINTS               [the three nodes' addresses, port 9042]
#   FT_HFS_DATA_DIR [<repo>/data]   the spec SearchParameters and compartments;
#                                   without them hfs serves only _id,
#                                   _lastUpdated and the common parameters and
#                                   ignores identifier with a warning
#   FT_HFS_CPUS [4]                 the container's CPU limit (its memory limit is 2 GiB)
#   FT_OUT [./ft-out]               hfs.log goes here
#
# hfs keeps its defaults otherwise: request timeout 10 s, connect timeout
# 5 s, sweeper on, poll 5 s, grace 30 s (crates/persistence/src/backends/
# cassandra/config.rs), so the rows test what a deployment runs.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../../.." && pwd)
project=${FT_PROJECT:-${THREE_NODE_PROJECT:-hfs-ft-cluster}}
prefix=${FT_SUBNET_PREFIX:-${CASSANDRA_CLUSTER_SUBNET_PREFIX:-10.59.143}}
mode=${FT_HFS_MODE:-container}
port=${FT_HFS_PORT:-29645}
bin=${FT_HFS_BIN:-$repo/target/debug/hfs}
out=${FT_OUT:-$PWD/ft-out}
name="$project-hfs"
contacts=${FT_CONTACT_POINTS:-$prefix.11:9042,$prefix.12:9042,$prefix.13:9042}
data_dir=${FT_HFS_DATA_DIR:-$repo/data}
mkdir -p "$out"
out=$(cd "$out" && pwd)

wait_ready() {
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 3 -w '%{http_code}' "http://127.0.0.1:$port/metadata" || true)
    [ "$code" = 200 ] && { echo "hfs ready on 127.0.0.1:$port"; return 0; }
    sleep 2
  done
  echo "hfs did not answer GET /metadata with 200 on 127.0.0.1:$port" >&2
  return 1
}

case "${1:-}" in
  start)
    [ -x "$bin" ] || { echo "no hfs binary at $bin" >&2; exit 1; }
    # Only start needs the data; stop must work without it.
    [ -f "$data_dir/search-parameters-r4.json" ] || { echo "no search-parameters-r4.json in $data_dir" >&2; exit 1; }
    # Absolute, as bin below: docker run reads a relative -v source such as
    # "data" as a named volume, not the directory just checked.
    data_dir=$(cd "$data_dir" && pwd)
    bin=$(cd "$(dirname "$bin")" && pwd)/$(basename "$bin")
    # The port must be free: only a refused connection counts (demo/README.md).
    rc=0; curl -s -m 2 -o /dev/null "http://127.0.0.1:$port/metadata" || rc=$?
    [ "$rc" = 7 ] || { echo "port $port is not free (curl exit $rc)" >&2; exit 1; }
    if [ "$mode" = container ]; then
      image=${FT_HFS_IMAGE:-$(docker inspect -f '{{.Config.Image}}' "$project-cassandra-1-1")}
      docker rm -f "$name" >/dev/null 2>&1 || true
      docker run -d --name "$name" --network "${project}_cluster" \
        -p "127.0.0.1:$port:8080" --memory 2g --memory-swap 2g --cpus "${FT_HFS_CPUS:-4}" \
        -v "$bin:/usr/local/bin/hfs-under-test:ro" -v "$data_dir:/hfs-data:ro" -w /tmp \
        -e HFS_DATA_DIR=/hfs-data \
        -e HFS_STORAGE_BACKEND=cassandra -e HFS_CASSANDRA_CONTACT_POINTS="$contacts" \
        -e HFS_SERVER_HOST=0.0.0.0 -e HFS_SERVER_PORT=8080 \
        -e HFS_BASE_URL="http://127.0.0.1:$port" -e HFS_LOG_LEVEL="${HFS_LOG_LEVEL:-info}" \
        --entrypoint /usr/local/bin/hfs-under-test "$image" > /dev/null
      echo "hfs container $name on ${project}_cluster, contact points $contacts"
      # Not ready: keep its log, and remove the container this start made, so
      # the next start finds the port free.
      wait_ready || { docker logs "$name" > "$out/hfs.log" 2>&1; tail -n 80 "$out/hfs.log" >&2
                      docker rm -f "$name" >/dev/null 2>&1; exit 1; }
    else
      HFS_STORAGE_BACKEND=cassandra HFS_CASSANDRA_CONTACT_POINTS="$contacts" \
      HFS_DATA_DIR="$data_dir" HFS_SERVER_HOST=127.0.0.1 HFS_SERVER_PORT="$port" HFS_BASE_URL="http://127.0.0.1:$port" \
      HFS_LOG_LEVEL="${HFS_LOG_LEVEL:-info}" nohup "$bin" > "$out/hfs.log" 2>&1 &
      echo $! > "$out/hfs.pid"
      echo "hfs pid $(cat "$out/hfs.pid") on the host, contact points $contacts"
      # Not ready: stop the process this start began (its log stays). It may
      # have exited already, and the pidfile goes either way: a later stop
      # must not signal a process that reused the PID.
      wait_ready || { tail -n 80 "$out/hfs.log" >&2; kill "$(cat "$out/hfs.pid")" 2>/dev/null || true
                      rm -f "$out/hfs.pid"; exit 1; }
    fi
    ;;
  stop)
    if [ "$mode" = container ]; then
      # Replace hfs.log only with a log docker gave: after a failed start the
      # container is gone, and its saved startup log must stay.
      if docker logs "$name" > "$out/hfs.log.tmp" 2>&1; then
        mv "$out/hfs.log.tmp" "$out/hfs.log"
      else
        rm -f "$out/hfs.log.tmp"
      fi
      docker rm -f "$name" >/dev/null 2>&1 || true
    elif [ -f "$out/hfs.pid" ]; then
      kill "$(cat "$out/hfs.pid")" 2>/dev/null || true
      rm -f "$out/hfs.pid"
    fi
    echo "hfs stopped; log in $out/hfs.log"
    ;;
  *)
    echo "usage: start-hfs.sh start|stop" >&2
    exit 64
    ;;
esac
