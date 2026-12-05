# A CQL client for row 3, run inside a node's container with the Python driver
# that ships with cqlsh (/opt/cassandra/lib/*.zip), so it needs nothing
# installed and reaches the nodes' own addresses from the cluster network.
# Started by row03_batch_coordinator_kill.py as:
#
#   docker exec -i <node> python3 - stream HOST TENANT DURATION_S INFLIGHT MAX RATE < batch_client.py
#   docker exec -i <node> python3 - readall HOST TENANT < batch_client.py
#
# stream: logged batches of two partitions, the shape of an index unit that
# spans two partitions (resources_by_type for Patient and for Observation, as
# the nightly job's pause scenario s4a), each with its own id b<i>, sent at
# LOCAL_QUORUM to HOST alone (WhiteListRoundRobinPolicy), so HOST is the
# coordinator of every batch, with INFLIGHT batches in flight at once and no
# driver retry, at most RATE batches a second (so the stream lasts its
# DURATION_S and MAX is only a bound). Prints one line per batch: "SENT i" once the
# driver has taken it (execute_async returned), and "ACK i" or "ERR i <error>",
# each with seconds since the epoch, in either order; "DONE" at the end.
#
# readall: every row of TENANT's two partitions at ALL, as one JSON line
# {"Patient": [ids], "Observation": [ids]}.
import glob
import json
import os
import sys
import threading
import time
from datetime import datetime, timezone

# As cqlsh.py does: the driver sits in a cassandra-driver-<version>/ folder
# inside its zip; the other zips (pyasyncore, futures, ...) at their root.
for z in sorted(glob.glob("/opt/cassandra/lib/*.zip")):
    name = os.path.splitext(os.path.basename(z))[0]
    if name.startswith("cassandra-driver-internal-only-"):
        sys.path.insert(0, os.path.join(z, "cassandra-driver-" + name[len("cassandra-driver-internal-only-"):]))
    else:
        sys.path.insert(0, z)

from cassandra import ConsistencyLevel  # noqa: E402
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile  # noqa: E402
from cassandra.policies import FallthroughRetryPolicy, WhiteListRoundRobinPolicy  # noqa: E402
from cassandra.query import BatchStatement, BatchType, SimpleStatement  # noqa: E402

mode, host, tenant = sys.argv[1], sys.argv[2], sys.argv[3]
out_lock = threading.Lock()


def say(*parts):
    with out_lock:
        print(" ".join(str(p) for p in parts), flush=True)


def connect(consistency):
    profile = ExecutionProfile(
        load_balancing_policy=WhiteListRoundRobinPolicy([host]),
        retry_policy=FallthroughRetryPolicy(),
        consistency_level=consistency,
        request_timeout=15,
    )
    cluster = Cluster([host], execution_profiles={EXEC_PROFILE_DEFAULT: profile},
                      connect_timeout=5, control_connection_timeout=5)
    return cluster, cluster.connect("helios")


if mode == "stream":
    duration, inflight, limit = float(sys.argv[4]), int(sys.argv[5]), int(sys.argv[6])
    rate = float(sys.argv[7])
    cluster, session = connect(ConsistencyLevel.LOCAL_QUORUM)
    insert = session.prepare(
        "INSERT INTO resources_by_type (tenant_id, resource_type, last_updated, id, version_id, fhir_version) "
        "VALUES (?, ?, ?, ?, 1, '4.0')")
    lu = datetime(2000, 1, 1, tzinfo=timezone.utc)
    slots = threading.Semaphore(inflight)
    outstanding = [0]

    def done(i, error=None):
        if error is None:
            say("ACK", i, f"{time.time():.3f}")
        else:
            say("ERR", i, f"{time.time():.3f}", type(error).__name__, str(error).replace("\n", " ")[:300])
        with out_lock:
            outstanding[0] -= 1
        slots.release()

    # Paced from the last batch actually sent, so a wait for a free slot is
    # not made up afterwards with a burst; the deadline is checked again once
    # a slot is free, so nothing is sent after it.
    start, i, next_at = time.time(), 0, time.time()
    while time.time() - start < duration and i < limit:
        ahead = next_at - time.time()
        if ahead > 0:
            time.sleep(ahead)
        if not slots.acquire(timeout=1):
            continue
        if time.time() - start >= duration:
            slots.release()
            break
        next_at = time.time() + 1 / rate
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.LOCAL_QUORUM)
        batch.add(insert, (tenant, "Patient", lu, f"b{i}"))
        batch.add(insert, (tenant, "Observation", lu, f"b{i}"))
        with out_lock:
            outstanding[0] += 1
        # SENT is stamped once execute_async has returned: the driver has put
        # the batch on the coordinator's connection by then. A line written
        # before the call would date a batch that a stall kept from being sent
        # until after the kill. An answer can print before its SENT line.
        try:
            future = session.execute_async(batch)
        except Exception as e:  # noqa: BLE001 - no host left: the batch was not sent
            say("SENT", i, f"{time.time():.3f}")
            done(i, e)
        else:
            say("SENT", i, f"{time.time():.3f}")
            future.add_callbacks(lambda _, i=i: done(i), lambda e, i=i: done(i, e))
        i += 1
    wait_start = time.time()
    while outstanding[0] > 0 and time.time() - wait_start < 30:
        time.sleep(0.2)
    say("DONE", i, f"{time.time():.3f}", "outstanding", outstanding[0])
    try:
        cluster.shutdown()
    except Exception:  # noqa: BLE001 - its coordinator may be gone
        pass

elif mode == "readall":
    cluster, session = connect(ConsistencyLevel.ALL)
    found = {}
    for rtype in ("Patient", "Observation"):
        stmt = SimpleStatement(
            "SELECT id FROM resources_by_type WHERE tenant_id = %s AND resource_type = %s",
            consistency_level=ConsistencyLevel.ALL, fetch_size=5000)
        found[rtype] = [row.id for row in session.execute(stmt, (tenant, rtype))]
    print(json.dumps(found), flush=True)
    cluster.shutdown()

else:
    sys.exit(f"unknown mode {mode}")
