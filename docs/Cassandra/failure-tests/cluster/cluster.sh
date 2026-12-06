#!/usr/bin/env bash
# Brings up, or removes, a three-node cluster of its own for the failure tests,
# from docker/cassandra/docker-compose.cluster.yml with the 512M-heap override
# (1700 MiB per node, 5,100 MiB in all), at RF 3 with the signed-off schema.
# The nightly CI job starts its own cluster (cassandra-three-node.yml) and
# does not use this script.
#
#   cluster.sh up      start, wait for three UN, apply keyspace-three-node.cql
#                      and schema.cql through node 1, wait for schema agreement
#   cluster.sh down    unpause, reconnect nothing, down -v: removes this
#                      project's containers, network and volumes only
#
# Settings (defaults in brackets):
#   FT_PROJECT [hfs-ft-cluster]       Compose project; never hfs-cassandra-3n
#                                     on a runner host, which the CI job owns
#   FT_SUBNET_PREFIX [CASSANDRA_CLUSTER_SUBNET_PREFIX, else 10.59.143]
#                                     the cluster network's /24
#   FT_HOST_PORT_1..3 [59352..59354]  published CQL ports on 127.0.0.1
#   FT_COMPOSE_OVERRIDE [docker/cassandra/docker-compose.cluster.heap512m.yml]
#                                     a second -f file (empty: the base file's
#                                     7.5 GiB profile)
#
# Check the Docker memory budget before "up" (docker/cassandra/README.md,
# "Three-node cluster", "Run").
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../../.." && pwd)
export FT_PROJECT=${FT_PROJECT:-hfs-ft-cluster}
# The CI job's own project (ADR-aacruzgon-0083): "down -v" would remove its
# cluster and volumes, and "up" would start a second one under its name.
if [ "$FT_PROJECT" = hfs-cassandra-3n ]; then
  echo "FT_PROJECT=hfs-cassandra-3n is the three-node CI job's own Compose project; use another (default hfs-ft-cluster)" >&2
  exit 64
fi
# The same order as start-hfs.sh and ftlib.py: FT_SUBNET_PREFIX, then
# CASSANDRA_CLUSTER_SUBNET_PREFIX, then 10.59.143.
export CASSANDRA_CLUSTER_SUBNET_PREFIX=${FT_SUBNET_PREFIX:-${CASSANDRA_CLUSTER_SUBNET_PREFIX:-10.59.143}}
export CASSANDRA_CLUSTER_HOST_PORT_1=${FT_HOST_PORT_1:-59352}
export CASSANDRA_CLUSTER_HOST_PORT_2=${FT_HOST_PORT_2:-59353}
export CASSANDRA_CLUSTER_HOST_PORT_3=${FT_HOST_PORT_3:-59354}
override=${FT_COMPOSE_OVERRIDE-$repo/docker/cassandra/docker-compose.cluster.heap512m.yml}
files=(-f "$repo/docker/cassandra/docker-compose.cluster.yml")
[ -n "$override" ] && files+=(-f "$override")
c() { docker compose -p "$FT_PROJECT" "${files[@]}" "$@"; }
n1="$FT_PROJECT-cassandra-1-1"

case "${1:-}" in
  up)
    c up -d --wait --wait-timeout 900
    for _ in $(seq 1 90); do
      up=$(docker exec -e MAX_HEAP_SIZE=128m "$n1" nodetool status 2>/dev/null | grep -c '^UN' || true)
      [ "$up" = 3 ] && break
      sleep 2
    done
    [ "$up" = 3 ] || { echo "node 1 sees $up nodes UN, not 3" >&2; exit 1; }
    docker cp "$repo/docker/cassandra/keyspace-three-node.cql" "$n1:/tmp/keyspace-three-node.cql"
    docker cp "$repo/docs/Cassandra/schema/schema.cql" "$n1:/tmp/schema.cql"
    docker exec "$n1" cqlsh --request-timeout 60 -f /tmp/keyspace-three-node.cql
    docker exec "$n1" cqlsh --request-timeout 60 -k helios -f /tmp/schema.cql
    # Schema agreement: one version, held by all three nodes. Only the "Schema
    # versions:" section counts; it ends at the next unindented line ("Stats
    # for all nodes:"), and Cassandra 5.0.9 prints a blank line after each
    # version inside it (DescribeCluster.java).
    # A probe that fails (nodetool exits non-zero, pipefail) is tried again
    # in the same loop; its partial output never counts as agreement.
    for _ in $(seq 1 60); do
      versions=$(docker exec -e MAX_HEAP_SIZE=128m "$n1" nodetool describecluster 2>/dev/null \
        | awk '/Schema versions:/ {f = 1; next} f && /^[^ \t]/ {f = 0} f && /\[/ {c++; if (/UNREACHABLE/) u++; n = split($0, a, ",")}
               END {print (c == 1 && !u && n == 3) ? "agreed" : (c + 0) " versions, " (u + 0) " unreachable, " (n + 0) " nodes in the last"}') \
        || versions="nodetool describecluster failed"
      [ "$versions" = agreed ] && break
      sleep 2
    done
    [ "$versions" = agreed ] || { echo "no schema agreement: $versions" >&2; exit 1; }
    docker exec -e MAX_HEAP_SIZE=128m "$n1" nodetool status
    echo "cluster $FT_PROJECT up: network ${FT_PROJECT}_cluster, nodes $CASSANDRA_CLUSTER_SUBNET_PREFIX.11 to .13"
    ;;
  down)
    for n in 1 2 3; do docker unpause "$FT_PROJECT-cassandra-$n-1" >/dev/null 2>&1 || true; done
    c down -v --remove-orphans
    ;;
  *)
    echo "usage: cluster.sh up|down" >&2
    exit 64
    ;;
esac
