#!/usr/bin/env bash
# Reproduces the Cassandra backend's case study and demonstration from a clone
# of the repository: one entry point over the recipes CI already runs
# (docs/Cassandra/reproduce/README.md). It calls the existing scripts rather
# than copying them:
#
#   --demo          (default) build hfs, run docs/Cassandra/demo/demo.py on
#                   PostgreSQL 18.6 and on Cassandra 5.0.9 through
#                   .github/scripts/demo-ci/run-demo.sh (demo.yml's five
#                   checks), and check the applied schema against
#                   docs/Cassandra/schema/expected-schema.txt
#   --inferno       the Inferno kit (utils/inferno-test-kit) on both
#                   backends, each test's result compared with the recorded
#                   utils/inferno-test-kit/results/*.json
#   --tests         the Cassandra test suites of the required job
#                   "Cassandra schema (single node)", against a fresh node
#   --failure       docs/Cassandra/failure-tests/single/run.py --crash-tests,
#                   then the three-node rows when Docker has room for them
#   --datasets      download the dataset release, check its SHA-256
#   --datasets-regenerate  regenerate the datasets with Synthea (Java 17+)
#                   and compare them with the committed checksums
#   --bench-smoke   a short run of the benchmark harness on both backends
#   --bench-full    print the commands of the full Step 8 benchmark (hours)
#   --results       download the results release, check it against the
#                   SHA-256 pinned below, compare it with the committed CSVs,
#                   and regenerate the committed tables with the results'
#                   tools/ scripts
#   --all           every stage above, --bench-full printed only
#   --check         check the prerequisites of the selected stages and stop
#
# Options: --out DIR (default target/reproduce/<UTC time>), --port-base N
# (default 28042; the script uses N to N+10 on 127.0.0.1), --cluster or
# --no-cluster (the three-node failure rows; default: run them only when
# Docker has 12 GiB or more), --remove-images (remove the images the stages
# use, the pinned database and Ruby images and hfs-inferno-kit:local, when
# they were not there before the run), -h.
#
# The databases run in Compose projects named hfs-repro-*, removed with their
# volumes when a stage ends and on exit; Ctrl-C stops the run. One run with a
# Docker stage at a time (the lock /tmp/hfs-repro.lock): a second one exits 2. Two containers
# are plain docker run ones, removed the same way: the Inferno kit's run
# (--rm) and the three-node rows' hfs-repro-cluster-hfs. Nothing outside the
# checkout and Docker is written: builds go to cargo's target directory,
# downloads to target/reproduce/cache.
#
# Docker: OrbStack or Docker Engine on Linux run every stage. Docker Desktop
# runs all but --inferno (the kit reaches hfs over the host network, which
# Docker Desktop gives only when its opt-in host networking is on) and the
# three-node rows (hfs runs on the host, which has no route to the nodes).
#
# Exit status: 0 when every selected stage passed, 1 when one failed, 2 when
# a prerequisite is missing, the arguments are wrong, or another run with a
# Docker stage is running (one at a time on a Docker host).
#
# Portable to the macOS bash 3.2.
set -uo pipefail

# --- where we are ------------------------------------------------------------

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../.." && pwd)
cd "$repo" || exit 2
if [ ! -f Cargo.toml ] || [ ! -d docs/Cassandra ]; then
	echo "reproduce.sh: $repo is not the root of an hfs-Cassandra-CS4411 checkout" >&2
	exit 2
fi

# Pinned inputs. The images are pinned by digest in the Compose files
# (docker/cassandra, docker/postgres, utils/inferno-test-kit), k6 by version
# and SHA-256 in bench.py, the Synthea jar by SHA-256 in generate_datasets.py,
# the crates by Cargo.lock (--locked).
GH_REPO=aacruzgon/hfs-Cassandra-CS4411
DATASETS_TAG=benchmark-datasets-2026-11-09
RESULTS_TAG=benchmark-results-2026-12-05
RESULTS_ASSET=benchmark-results-step8-2026-12-05.tar.gz
# The archive's SHA-256, pinned here so a replaced release fails (ADR-aacruzgon-0122
# records the same digest).
RESULTS_SHA256=d46a8d5a484d7a611df265ec4b9ac0e6bdcf5650b45769047b9965897cb97166
RESULTS_DIR=docs/Cassandra/benchmark/results/step8-2026-12-05
INFERNO_EXPECTED_TESTS=43
AT_LIMIT_TEST=backends::cassandra::session::node_tests::a_batch_over_the_statement_limit_is_refused_and_sends_nothing
RUST_MIN=$(awk -F'"' '/^rust-version/ {print $2; exit}' Cargo.toml)

# --- arguments ---------------------------------------------------------------

usage() { sed -n '2,/^set -uo pipefail/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'; }

stages=()
out=
port_base=28042
cluster=auto
remove_images=no
check_only=no
add_stage() { stages+=("$1"); }
while [ $# -gt 0 ]; do
	case "$1" in
	--demo | --inferno | --tests | --failure | --datasets | --datasets-regenerate | --bench-smoke | --bench-full | --results)
		add_stage "${1#--}" ;;
	--all)
		for s in datasets results demo inferno tests failure bench-smoke datasets-regenerate bench-full; do add_stage "$s"; done ;;
	--check) check_only=yes ;;
	--out) out=${2:?--out needs a directory}; shift ;;
	--port-base) port_base=${2:?--port-base needs a number}; shift ;;
	--cluster) cluster=yes ;;
	--no-cluster) cluster=no ;;
	--remove-images) remove_images=yes ;;
	-h | --help) usage; exit 0 ;;
	*) echo "reproduce.sh: unknown argument $1 (see --help)" >&2; exit 2 ;;
	esac
	shift
done
[ ${#stages[@]} -gt 0 ] || stages=(demo)
# Run in a fixed order whatever order they were given in, each once: the
# downloads first (the smoke benchmark needs the datasets), the long ones last.
ordered=()
for s in datasets results demo inferno tests failure bench-smoke datasets-regenerate bench-full; do
	for t in "${stages[@]}"; do
		if [ "$s" = "$t" ]; then ordered+=("$s"); break; fi
	done
done
stages=("${ordered[@]}")
want() { local s; for s in "${stages[@]}"; do [ "$s" = "$1" ] && return 0; done; return 1; }

# hfs reads every HFS_* variable, and warns about the ones it does not know;
# the failure tests read FT_* and let the shell's values win over a row's own.
# Start from none, so a developer's shell cannot change what is reproduced.
# Before the ports below: FT_CQL_PORT and FT_HFS_PORT are the script's own.
for v in $(compgen -e | grep -E '^(HFS_|FT_|RUST_LOG$|OTEL_)' || true); do unset "$v"; done
if ! [[ $port_base =~ ^[1-9][0-9]*$ ]] || [ $((port_base + 10)) -ge 32768 ]; then
	echo "reproduce.sh: --port-base must be a whole number with N+10 below 32768 (Linux's ephemeral range)" >&2
	exit 2
fi
CASS_PORT=$port_base PG_PORT=$((port_base + 1)) HFS_PORT=$((port_base + 2))
FT_CQL_PORT=$((port_base + 3)) FT_HFS_PORT=$((port_base + 4))
BENCH_DB_PORT=$((port_base + 5)) BENCH_HFS_PORT=$((port_base + 6))
CL_PORT_1=$((port_base + 7)) CL_PORT_2=$((port_base + 8)) CL_PORT_3=$((port_base + 9)) CL_HFS_PORT=$((port_base + 10))
P_CASS=hfs-repro-cassandra P_PG=hfs-repro-postgres P_FT=hfs-repro-ft P_CLUSTER=hfs-repro-cluster
P_BENCH_CASS=hfs-repro-bench-cassandra P_BENCH_PG=hfs-repro-bench-postgres
CL_SUBNET=10.59.147

stamp=$(date -u +%Y%m%dT%H%M%SZ)
[ -n "$out" ] || out=target/reproduce/$stamp
mkdir -p "$out" || exit 2
out=$(cd "$out" && pwd)
cache=$repo/target/reproduce/cache
mkdir -p "$cache" "$out/logs" "$out/bin"

# The project's CI budget (ADR-aacruzgon-0088): at most 4 rustc processes and
# line-tables-only debug info, unless the caller says otherwise.
export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-4}
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
export CARGO_INCREMENTAL=${CARGO_INCREMENTAL:-0}
export CARGO_TERM_COLOR=never

os=$(uname -s)
say() { printf '%s\n' "$*"; }
hr() { say "------------------------------------------------------------------------"; }
now() { date +%s; }
sha256() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$@"; else shasum -a 256 "$@"; fi; }
sha256_check() { if command -v sha256sum >/dev/null 2>&1; then sha256sum -c "$@"; else shasum -a 256 -c "$@"; fi; }

# --- clean-up ----------------------------------------------------------------
# A stage runs in a subshell (its output is tee'd to a log), so what it starts
# is written to two files that the clean-up reads: the hfs processes, and the
# Compose projects with their files. Named for this run's pid, so another run
# given the same --out never truncates or reads them.

pids_file=$out/.pids.$$
projects_file=$out/.projects.$$
: >"$pids_file"
: >"$projects_file"
track_pid() { echo "$1" >>"$pids_file"; }
track_project() { echo "$1 $2" >>"$projects_file"; }  # project, compose file(s) joined by ':'

stop_pid() {
	local pid=$1
	kill "$pid" 2>/dev/null || return 0
	for _ in $(seq 30); do kill -0 "$pid" 2>/dev/null || return 0; sleep 1; done
	kill -9 "$pid" 2>/dev/null || true
}
compose_down() {
	local project=$1 files=$2 args=() f
	local IFS=:
	for f in $files; do args+=(-f "$f"); done
	unset IFS
	docker compose -p "$project" "${args[@]}" down -v --remove-orphans >/dev/null 2>&1
}
# A project whose teardown fails (Docker unavailable) stays in the record, so
# the clean-up on exit tries it again.
cleanup_all() {
	local pid project files left=$projects_file.left
	if [ -s "$pids_file" ]; then
		while read -r pid; do [ -n "$pid" ] && stop_pid "$pid"; done <"$pids_file"
		: >"$pids_file"
	fi
	if [ -s "$projects_file" ]; then
		: >"$left"
		if grep -q "^$P_CLUSTER " "$projects_file"; then
			FT_PROJECT=$P_CLUSTER FT_OUT=$out/failure/cluster \
				bash docs/Cassandra/failure-tests/cluster/start-hfs.sh stop >/dev/null 2>&1 || true
			docker rm -f "$P_CLUSTER-hfs" >/dev/null 2>&1 || true
			FT_PROJECT=$P_CLUSTER FT_SUBNET_PREFIX=$CL_SUBNET \
				bash docs/Cassandra/failure-tests/cluster/cluster.sh down >/dev/null 2>&1 ||
				grep "^$P_CLUSTER " "$projects_file" | head -1 >>"$left"
		fi
		sort -u "$projects_file" | while read -r project files; do
			[ "$project" = "$P_CLUSTER" ] && continue
			compose_down "$project" "$files" || { echo "$project $files" >>"$left"; continue; }
			# The benchmark harness's snapshot volumes, labelled with its project.
			for v in $(docker volume ls -q --filter "label=hfsbench.project=$project" 2>/dev/null); do
				docker volume rm "$v" >/dev/null 2>&1 || true
			done
		done
		mv "$left" "$projects_file"
	fi
}

# The images the stages use: the digests pinned in the Compose files and the
# kit's Dockerfile, and the kit's own image. --remove-images removes those of
# them that were not there before the run, and nothing else.
own_images() {
	echo hfs-inferno-kit:local
	awk '/^[[:space:]]*image:.*@sha256:/ {print $2} /^FROM / {print $2}' \
		docker/cassandra/docker-compose.yml docker/postgres/docker-compose.yml utils/inferno-test-kit/Dockerfile 2>/dev/null
}
# Only a run that holds the Docker lock (below) takes the snapshot, after it
# has the lock, and removes images: a run without it (--check, a refused run,
# one with no Docker stage) never removes an image another run built.
images_before=$out/.images-before.$$
: >"$images_before"
snapshot_images() {
	[ "$remove_images" = yes ] && [ "$lock_held" = yes ] || return 0
	local i
	for i in $(own_images); do docker image inspect "$i" >/dev/null 2>&1 && echo "$i" >>"$images_before"; done
}
remove_new_images() {
	[ "$remove_images" = yes ] && [ "$lock_held" = yes ] || return 0
	local i
	for i in $(own_images); do
		grep -qxF "$i" "$images_before" && continue
		docker image inspect "$i" >/dev/null 2>&1 || continue
		say "Removing the image $i, which was not there before the run"
		docker image rm "$i" 2>&1 | sed 's/^/  /' || true
	done
}

# One run at a time on a Docker host: the Compose projects, the containers'
# names and the cluster's subnet are fixed, so a second run's reset (down -v)
# or clean-up would remove the first run's databases, whatever its --out and
# --port-base. A run with a Docker stage holds this lock (below) while it runs.
lock=/tmp/hfs-repro.lock
lock_held=no

main_exit() {
	local rc=$?
	trap - EXIT INT TERM
	cleanup_all
	if [ -s "$projects_file" ]; then
		say "Could not remove these Compose projects (is Docker running?); remove them with docker compose -p NAME down -v:"
		sed 's/ .*//; s/^/  /' "$projects_file"
		[ "$rc" -ne 0 ] || rc=1
	fi
	remove_new_images
	rm -f "$pids_file" "$projects_file" "$images_before"
	# The lock itself is released by the kernel when this shell exits.
	[ "$lock_held" = yes ] && rm -f "$lock.owner"
	exit "$rc"
}
trap main_exit EXIT
trap 'echo; echo "Interrupted: stopping hfs and removing the hfs-repro-* containers"; exit 130' INT TERM

# --- prerequisites -----------------------------------------------------------

missing=()
need() { missing+=("$1"); }
version_ge() {  # version_ge A B: A >= B, dotted numbers
	python3 - "$1" "$2" <<'PY' 2>/dev/null
import sys
def parts(v): return [int(x) for x in v.split(".") if x.isdigit()]
sys.exit(0 if parts(sys.argv[1]) >= parts(sys.argv[2]) else 1)
PY
}
docker_os() { docker info --format '{{.OperatingSystem}}' 2>/dev/null; }
docker_desktop() { case "$(docker_os)" in *"Docker Desktop"*) return 0 ;; *) return 1 ;; esac; }
docker_mem_mib() { docker info --format '{{.MemTotal}}' 2>/dev/null | awk '{printf "%d", $1 / 1048576}'; }
# The memory limits of the containers running now, in MiB.
docker_used_mib() {
	local ids
	ids=$(docker ps -q 2>/dev/null)
	[ -n "$ids" ] || { echo 0; return; }
	docker inspect -f '{{.HostConfig.Memory}}' $ids 2>/dev/null | awk '{s += $1} END {printf "%d", s / 1048576}'
}
free_disk_gib() { df -Pk "$repo" | awk 'NR == 2 {printf "%d", $4 / 1048576}'; }

stage_needs() {  # stage -> "docker rust java memMiB diskGiB minutes"
	case "$1" in
	demo) echo "docker rust - 3584 25 6" ;;
	inferno) echo "docker rust - 4096 15 12" ;;
	tests) echo "docker rust - 3584 25 10" ;;
	failure) echo "docker rust - 3584 25 45" ;;
	datasets) echo "- - - 0 1 1" ;;
	datasets-regenerate) echo "- - java 0 3 1" ;;
	bench-smoke) echo "docker rust - 3584 15 15" ;;
	bench-full) echo "- - - 0 0 0" ;;
	results) echo "- - - 0 1 1" ;;
	esac
}

check_prerequisites() {
	local s docker_needed=no rust_needed=no java_needed=no mem_needed=0 disk_needed=0 n u
	for s in "${stages[@]}"; do
		set -- $(stage_needs "$s")
		[ "$1" = docker ] && docker_needed=yes
		[ "$2" = rust ] && rust_needed=yes
		[ "$3" = java ] && java_needed=yes
		[ "$4" -gt "$mem_needed" ] && mem_needed=$4
		disk_needed=$((disk_needed + $5))
	done
	# --cluster runs the three-node rows whatever Docker has: they need 7,200
	# MiB of room (stage_failure), more than the single-node tests.
	if want failure && [ "$cluster" = yes ] && [ "$mem_needed" -lt 7200 ]; then mem_needed=7200; fi
	# Builds share target/, so the disk the stages need does not add up.
	[ "$disk_needed" -gt 40 ] && disk_needed=40

	command -v git >/dev/null || need "git: https://git-scm.com/downloads"
	command -v curl >/dev/null || need "curl: your package manager (apt install curl)"
	command -v shasum >/dev/null || command -v sha256sum >/dev/null || need "sha256sum or shasum (coreutils or perl)"
	if command -v python3 >/dev/null; then
		python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3, 9) else 1)' ||
			need "Python 3.9 or later (found $(python3 -V 2>&1)): https://www.python.org/downloads/"
	else
		need "Python 3.9 or later: https://www.python.org/downloads/"
	fi
	if [ "$docker_needed" = yes ]; then
		if ! command -v docker >/dev/null; then
			need "Docker with Compose v2: https://docs.docker.com/get-docker/ (on a Mac, Docker Desktop or OrbStack)"
		elif ! docker info >/dev/null 2>&1; then
			need "a running Docker daemon: start Docker Desktop, OrbStack, or 'systemctl start docker'"
		elif ! docker compose version >/dev/null 2>&1; then
			need "Docker Compose v2 (the 'docker compose' plugin): https://docs.docker.com/compose/install/"
		else
			n=$(docker_mem_mib)
			if [ "${n:-0}" -lt "$mem_needed" ]; then
				need "Docker allowed at least $mem_needed MiB of memory (it has ${n:-?} MiB): raise it in Docker Desktop's or OrbStack's settings"
			elif want failure && [ "$cluster" = yes ]; then
				# The rows check docker_room 7200 after the single-node tests;
				# check the room now too, so they do not fail 40 minutes in.
				u=$(docker_used_mib)
				[ $((${n:-0} - ${u:-0})) -ge 7200 ] ||
					need "7,200 MiB of Docker memory free of running containers' limits for --cluster (Docker has $n MiB; running containers' limits take $u MiB): stop other containers"
			fi
			if docker_desktop; then
				want inferno && need "--inferno needs OrbStack or Docker Engine on Linux: the kit reaches hfs with docker run --network host, which Docker Desktop gives only when its opt-in host networking is on (Settings > Resources > Network). Drop --inferno here, or run it with OrbStack"
				want failure && [ "$cluster" = yes ] && [ "$os" != Linux ] && need "--cluster needs OrbStack or Docker Engine on Linux: on a Mac the three-node rows run hfs on the host, and Docker Desktop gives the host no route to the nodes. Drop --cluster here"
			fi
		fi
	fi
	if [ "$rust_needed" = yes ]; then
		if ! command -v cargo >/dev/null || ! command -v rustc >/dev/null; then
			need "the Rust toolchain, $RUST_MIN or later: https://rustup.rs (then 'rustup default stable')"
		else
			n=$(rustc -V | awk '{print $2}')
			version_ge "$n" "$RUST_MIN" || need "Rust $RUST_MIN or later, the workspace's rust-version (found $n): rustup update stable"
		fi
		if [ "$os" = Linux ]; then
			command -v cc >/dev/null || need "a C compiler and linker: apt install build-essential pkg-config libssl-dev"
			# openssl-sys (through reqwest's native-tls) needs pkg-config and the OpenSSL headers.
			if ! command -v pkg-config >/dev/null; then
				need "pkg-config: apt install pkg-config libssl-dev"
			elif ! pkg-config --exists openssl; then
				need "the OpenSSL development files: apt install libssl-dev"
			fi
		fi
	fi
	if [ "$java_needed" = yes ]; then
		if command -v java >/dev/null; then
			n=$(java -XshowSettings:properties -version 2>&1 | awk -F'= ' '/java.specification.version/ {print $2; exit}')
			version_ge "${n:-0}" 17 || need "Java 17 or later for Synthea (found ${n:-unknown}): https://adoptium.net"
		else
			need "Java 17 or later for Synthea: https://adoptium.net (or drop --datasets-regenerate)"
		fi
	fi
	n=$(free_disk_gib)
	if [ "${n:-0}" -lt "$disk_needed" ]; then
		need "$disk_needed GiB free on the disk of $repo (has ${n:-?} GiB)"
	fi
}

print_resources() {
	local s
	say "Stages selected, with what each needs (measured; see README.md):"
	printf '  %-20s %-22s %-11s %s\n' stage "Docker memory limits" "free disk" "time (cold build included)"
	for s in "${stages[@]}"; do
		set -- $(stage_needs "$s")
		printf '  %-20s %-22s %-11s %s\n' "$s" "$4 MiB" "$5 GiB" "about $6 min"
	done
	say "  (measured from a fresh clone on an M3 Pro laptop and a Ryzen 7 5800X; the first stage"
	say "  that builds hfs includes the build; --cluster adds about 25 min to --failure)"
}

# --- the environment record --------------------------------------------------

record_environment() {
	python3 - "$out/environment.json" "$repo" <<'PY'
import json, os, platform, shutil, subprocess, sys
from datetime import datetime, timezone
out, repo = sys.argv[1], sys.argv[2]
def run(*cmd):
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, cwd=repo, timeout=60)
        return (p.stdout or p.stderr).strip() or None
    except (OSError, subprocess.SubprocessError):
        return None
def cpu():
    if platform.system() == "Darwin":
        return run("sysctl", "-n", "machdep.cpu.brand_string")
    try:
        return next(l.split(":", 1)[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name"))
    except (OSError, StopIteration):
        return None
def mem_bytes():
    if platform.system() == "Darwin":
        v = run("sysctl", "-n", "hw.memsize"); return int(v) if v else None
    try:
        return next(int(l.split()[1]) * 1024 for l in open("/proc/meminfo") if l.startswith("MemTotal"))
    except (OSError, StopIteration):
        return None
def os_name():
    if platform.system() == "Darwin":
        return "macOS " + (run("sw_vers", "-productVersion") or "")
    try:
        return next(l.split("=", 1)[1].strip().strip('"') for l in open("/etc/os-release") if l.startswith("PRETTY_NAME"))
    except (OSError, StopIteration):
        return platform.system()
images = []
for f in ("docker/cassandra/docker-compose.yml", "docker/postgres/docker-compose.yml",
          "utils/inferno-test-kit/docker-compose.yml", "utils/inferno-test-kit/Dockerfile"):
    for line in open(os.path.join(repo, f)):
        s = line.strip()
        if s.startswith("image:") and "@sha256:" in s or s.startswith("FROM "):
            images.append({"file": f, "image": s.split(None, 1)[1].split(" #")[0]})
status = run("git", "status", "--porcelain", "--untracked-files=no")
record = {
    "recorded_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "commit": run("git", "rev-parse", "HEAD"),
    "describe": run("git", "describe", "--always", "--dirty"),
    "branch": run("git", "rev-parse", "--abbrev-ref", "HEAD"),
    "tracked_files_changed": len(status.splitlines()) if status else 0,
    "machine": {"os": os_name(), "kernel": platform.release(), "arch": platform.machine(),
                "cpu": cpu(), "logical_cpus": os.cpu_count(), "memory_bytes": mem_bytes()},
    "tools": {
        "bash": os.environ.get("BASH_VERSION_STR"),
        "python3": platform.python_version(),
        "rustc": run("rustc", "-V"), "cargo": run("cargo", "-V"),
        "docker_client": run("docker", "version", "--format", "{{.Client.Version}}"),
        "docker_server": run("docker", "version", "--format", "{{.Server.Version}}"),
        "docker_compose": run("docker", "compose", "version", "--short"),
        "docker_mem_total_bytes": run("docker", "info", "--format", "{{.MemTotal}}"),
        "docker_cpus": run("docker", "info", "--format", "{{.NCPU}}"),
        "docker_os": run("docker", "info", "--format", "{{.OperatingSystem}}"),
        "java": (run("java", "-version") or "").splitlines()[0] if shutil.which("java") else None,
    },
    "cargo_env": {k: os.environ.get(k) for k in ("CARGO_BUILD_JOBS", "CARGO_PROFILE_DEV_DEBUG", "CARGO_INCREMENTAL")},
    "pinned_images": images,
    "cargo_lock_sha256": run("python3", "-c", "import hashlib,sys; print(hashlib.sha256(open('Cargo.lock','rb').read()).hexdigest())"),
}
with open(out, "w") as f:  # closed here, so a failed write is an error, not ignored
    json.dump(record, f, indent=2)
print(f"commit {record['commit']} ({record['describe']}), {record['machine']['os']} {record['machine']['arch']}, "
      f"{record['machine']['cpu']}, {record['tools']['rustc']}, Docker {record['tools']['docker_server']}")
PY
}

# --- helpers the stages share ------------------------------------------------

# One line per result inside a stage, collected for the summary.
note() { echo "$1" >>"$out/logs/$stage.notes"; say "  >> $1"; }

docker_room() {  # docker_room MiB: Docker has room for MiB more of limits
	local total used
	total=$(docker_mem_mib) used=$(docker_used_mib)
	if [ $((total - used)) -lt "$1" ]; then
		say "Docker has $total MiB, and running containers' limits already take $used MiB: $1 MiB more does not fit."
		say "Stop other containers, or give Docker more memory, and run this stage again."
		return 1
	fi
}

# What a binary in $out/bin was built from: the commit, and "-dirty" when
# tracked files differ from it. A binary is reused only when it was built from
# the current commit and the tree is clean, so a reused --out never runs an
# hfs built at another commit.
source_key() {
	local head
	head=$(git rev-parse HEAD 2>/dev/null) || { echo unknown-dirty; return; }
	if [ -n "$(git status --porcelain --untracked-files=no 2>/dev/null)" ]; then echo "$head-dirty"; else echo "$head"; fi
}
# Cargo's target directory: CARGO_TARGET_DIR or build.target-dir when set,
# ./target otherwise.
cargo_target_dir() {
	cargo metadata --format-version 1 --no-deps 2>/dev/null |
		python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])'
}
# build_hfs NAME PROFILE-DIR WHAT CARGO-ARGS...: build hfs and copy it to $out/bin/NAME.
build_hfs() {
	local name=$1 profile=$2 what=$3 key dir
	shift 3
	key=$(source_key)
	if [ -x "$out/bin/$name" ] && [ "$(cat "$out/bin/$name.commit" 2>/dev/null)" = "$key" ] && [ "${key%-dirty}" = "$key" ]; then
		say "$name: reusing $out/bin/$name, built from $key"
		return 0
	fi
	say "$what"
	rm -f "$out/bin/$name" "$out/bin/$name.commit"
	cargo build --locked -p helios-hfs --bin hfs "$@" || return 1
	dir=$(cargo_target_dir) && [ -n "$dir" ] || { say "cargo metadata did not give the target directory"; return 1; }
	cp "$dir/$profile/hfs" "$out/bin/$name" || return 1
	echo "$key" >"$out/bin/$name.commit"
	say "$name: $("$out/bin/$name" --version 2>&1 | head -1), from $key, sha256 $(sha256 "$out/bin/$name" | cut -c1-16)"
}
cargo_build_hfs_debug() {  # hfs with both backends, debug: demo.yml's build
	build_hfs hfs-debug debug "Building hfs (debug, R4, postgres, cassandra), as demo.yml does. Cold, about 2 minutes on the machines measured." \
		--no-default-features --features R4,postgres,cassandra
}
cargo_build_hfs_release() {  # the benchmark's and the recorded Inferno runs' build
	build_hfs hfs-release release "Building hfs (release, cassandra, postgres), as the benchmark and the recorded Inferno runs did. Cold, 5 to 8 minutes on the machines measured." \
		--release --features cassandra,postgres
}

C_FILE=docker/cassandra/docker-compose.yml
PG_FILE=docker/postgres/docker-compose.yml
cass() { docker compose -p "$P_CASS" -f "$C_FILE" "$@"; }
pg() { docker compose -p "$P_PG" -f "$PG_FILE" "$@"; }

cassandra_fresh() {  # a fresh node with the keyspace and the ten tables
	track_project "$P_CASS" "$C_FILE"
	cass down -v --remove-orphans >/dev/null 2>&1
	docker_room 3072 || return 1
	CASSANDRA_HOST_PORT=$CASS_PORT cass up -d --wait --wait-timeout 240 || { cass logs --tail 50; return 1; }
	cass cp docs/Cassandra/schema/keyspace-single-node.cql cassandra:/tmp/ &&
		cass cp docs/Cassandra/schema/schema.cql cassandra:/tmp/ &&
		cass exec -T cassandra cqlsh -f /tmp/keyspace-single-node.cql &&
		cass exec -T cassandra cqlsh -k helios -f /tmp/schema.cql
}
postgres_fresh() {
	track_project "$P_PG" "$PG_FILE"
	pg down -v --remove-orphans >/dev/null 2>&1
	docker_room 3072 || return 1
	PG_HOST_PORT=$PG_PORT pg up -d --wait --wait-timeout 240 || { pg logs --tail 50; return 1; }
}

# start_hfs BACKEND BIN LOG: hfs on 127.0.0.1:$HFS_PORT, waits for /metadata.
hfs_pid=
start_hfs() {
	local backend=$1 bin=$2 log=$3 rc=0 code
	curl -s -m 2 -o /dev/null "http://127.0.0.1:$HFS_PORT/metadata" || rc=$?
	if [ "$rc" -ne 7 ]; then
		say "port $HFS_PORT is not free (curl exit $rc): stop what holds it, or pass another --port-base"
		return 1
	fi
	if [ "$backend" = cassandra ]; then
		HFS_STORAGE_BACKEND=cassandra HFS_CASSANDRA_CONTACT_POINTS=127.0.0.1:$CASS_PORT \
			HFS_SERVER_HOST=127.0.0.1 HFS_SERVER_PORT=$HFS_PORT HFS_BASE_URL=http://127.0.0.1:$HFS_PORT \
			"$bin" >"$log" 2>&1 &
	else
		HFS_STORAGE_BACKEND=postgres HFS_DATABASE_URL=postgresql://helios:helios@127.0.0.1:$PG_PORT/helios \
			HFS_SERVER_HOST=127.0.0.1 HFS_SERVER_PORT=$HFS_PORT HFS_BASE_URL=http://127.0.0.1:$HFS_PORT \
			"$bin" >"$log" 2>&1 &
	fi
	hfs_pid=$!
	track_pid "$hfs_pid"
	for _ in $(seq 1 150); do
		code=$(curl -s -o /dev/null -m 3 -w '%{http_code}' "http://127.0.0.1:$HFS_PORT/metadata" || true)
		[ "$code" = 200 ] && { say "hfs ($backend) answers on 127.0.0.1:$HFS_PORT, pid $hfs_pid"; return 0; }
		kill -0 "$hfs_pid" 2>/dev/null || { say "hfs exited; the end of its log:"; tail -20 "$log"; return 1; }
		sleep 2
	done
	say "hfs did not answer GET /metadata in 300 s; the end of its log:"
	tail -20 "$log"
	return 1
}
# Stops the stage's hfs and drops its pid from the record, so the clean-up on
# exit never signals a process that was given the same pid since.
stop_hfs() {
	[ -n "$hfs_pid" ] || return 0
	stop_pid "$hfs_pid"
	grep -vx "$hfs_pid" "$pids_file" >"$pids_file.tmp"
	mv "$pids_file.tmp" "$pids_file"
	hfs_pid=
}

# The schema check of the required job: re-applying schema.cql is silent, the
# keyspace holds ten tables, and system_schema matches expected-schema.txt
# (ADR-aacruzgon-0026). Through cqlsh inside the node, so no cqlsh on the host.
schema_check() {
	local dir=$1 again rc=0 tables
	again=$(cass exec -T cassandra cqlsh -k helios -f /tmp/schema.cql 2>&1) || rc=$?
	again=$(printf '%s\n' "$again" | grep -v 'cqlsh was built against' || true)
	if [ "$rc" -ne 0 ] || [ -n "$again" ]; then say "re-applying schema.cql exited $rc and printed: $again"; return 1; fi
	tables=$(cass exec -T cassandra cqlsh -e \
		"SELECT table_name FROM system_schema.tables WHERE keyspace_name = 'helios'" 2>/dev/null |
		awk 'NF == 1 && $1 !~ /^(table_name|-+)$/')
	[ "$(echo "$tables" | wc -l | tr -d ' ')" = 10 ] || { say "the helios keyspace has these tables, not ten: $tables"; return 1; }
	q() {
		cass exec -T cassandra cqlsh -e "$1" 2>/dev/null |
			awk -F'|' 'NF > 1 && !/^-/ { out = ""; for (i = 1; i <= NF; i++) { gsub(/^ +| +$/, "", $i); out = out (i > 1 ? " " : "") $i }; print out }' |
			tail -n +2 | LC_ALL=C sort
	}
	{
		echo "# columns: table column kind position clustering_order type"
		q "SELECT table_name, column_name, kind, position, clustering_order, type FROM system_schema.columns WHERE keyspace_name = 'helios'"
		echo "# options: table gc_grace_seconds default_time_to_live compaction_class scaling_parameters"
		q "SELECT table_name, gc_grace_seconds, default_time_to_live, compaction['class'], compaction['scaling_parameters'] FROM system_schema.tables WHERE keyspace_name = 'helios'"
	} >"$dir/actual-schema.txt"
	if diff -u docs/Cassandra/schema/expected-schema.txt "$dir/actual-schema.txt" >"$dir/schema.diff"; then
		say "schema matches docs/Cassandra/schema/expected-schema.txt ($(grep -vc '^#' "$dir/actual-schema.txt") rows)"
	else
		say "schema differs from expected-schema.txt:"; cat "$dir/schema.diff"; return 1
	fi
}

# --- the stages --------------------------------------------------------------

# Each stage starts from an empty folder of its own under $out, so a reused
# --out holds only this run's files (run-demo.sh refuses an existing hfs.log,
# and the smoke check counts every runs.csv row).
fresh_dir() { rm -rf "$1" && mkdir -p "$1"; }

stage_demo() {
	local dir=$out/demo ok=0
	fresh_dir "$dir"
	cargo_build_hfs_debug || { note "build failed"; return 1; }
	track_project "$P_PG" "$PG_FILE"
	track_project "$P_CASS" "$C_FILE"
	docker_room 3072 || return 1
	say "Demonstration on PostgreSQL 18.6 (run-demo.sh, the five checks of roadmap row 8.6)"
	if DEMO_HFS_BIN=$out/bin/hfs-debug DEMO_HFS_PORT=$HFS_PORT COMPOSE_PROJECT=$P_PG DB_HOST_PORT=$PG_PORT \
		RUN_DIR=$dir/postgres bash .github/scripts/demo-ci/run-demo.sh postgres; then
		note "demo on PostgreSQL: PASS ($(tail -1 "$dir/postgres/demo.out"))"
	else
		note "demo on PostgreSQL: FAIL (see $dir/postgres/result.json)"; ok=1
	fi
	compose_down "$P_PG" "$PG_FILE"
	say "Demonstration on Cassandra 5.0.9"
	if DEMO_HFS_BIN=$out/bin/hfs-debug DEMO_HFS_PORT=$HFS_PORT COMPOSE_PROJECT=$P_CASS DB_HOST_PORT=$CASS_PORT \
		RUN_DIR=$dir/cassandra bash .github/scripts/demo-ci/run-demo.sh cassandra; then
		note "demo on Cassandra: PASS ($(tail -1 "$dir/cassandra/demo.out"))"
	else
		note "demo on Cassandra: FAIL (see $dir/cassandra/result.json)"; ok=1
	fi
	say "Schema check on the same node (the required job's three checks)"
	if [ -n "$(cass ps -q cassandra 2>/dev/null)" ] && schema_check "$dir"; then
		note "schema check: PASS"
	else
		note "schema check: FAIL"; ok=1
	fi
	compose_down "$P_CASS" "$C_FILE"
	return $ok
}

# Compare a run's results JSON with the recorded one, test by test.
inferno_compare() {  # run.json recorded.json label
	python3 - "$1" "$2" "$3" "$INFERNO_EXPECTED_TESTS" <<'PY'
import collections, json, os, sys
run, recorded, label, expected = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
if not os.path.exists(run) or os.path.getsize(run) == 0:
    sys.exit(f"{label}: {run} is missing or empty")
def results(path):
    return {r["test_id"]: r["result"] for r in json.load(open(path)) if r.get("test_id")}
got, want = results(run), results(recorded)
counts = collections.Counter(got.values())
print(f"{label}: {len(got)} tests, " + ", ".join(f"{n} {k}" for k, n in sorted(counts.items()))
      + f"; recorded: {sum(v == 'pass' for v in want.values())} of {len(want)} pass")
differ = sorted(t for t in set(got) | set(want) if got.get(t) != want.get(t))
for t in differ:
    print(f"  {t}: {got.get(t)} here, {want.get(t)} recorded")
if len(got) != expected or differ:
    sys.exit(1)
PY
}

stage_inferno() {
	local dir=$out/inferno ok=0 backend url=http://127.0.0.1:$HFS_PORT rc
	fresh_dir "$dir"
	cargo_build_hfs_release || { note "build failed"; return 1; }
	say "Building the kit's image (Ruby 3.3.6 and inferno_core 1.4.4, pinned)"
	# The image docker-compose.yml's inferno service builds (context ./, tag
	# hfs-inferno-kit:local), with plain docker build: `docker compose build`
	# needs buildx 0.17 or later, which an older Docker Engine (26.1 on
	# Debian 13) lacks. utils/inferno-test-kit/run.sh then finds the image.
	docker build -t hfs-inferno-kit:local utils/inferno-test-kit || { note "the kit's image did not build"; return 1; }
	for backend in cassandra postgres; do
		say "Inferno kit on $backend"
		if [ "$backend" = cassandra ]; then cassandra_fresh; else postgres_fresh; fi || {
			note "$backend did not start"; ok=1; continue
		}
		docker_room 768 || { ok=1; continue; }
		if start_hfs "$backend" "$out/bin/hfs-release" "$dir/hfs-$backend.log"; then
			rc=0
			utils/inferno-test-kit/run.sh execute "$url" "$dir/$backend.json" || rc=$?
			say "inferno execute exited $rc (0: all passed, 3: a test failed)"
			kill -0 "$hfs_pid" 2>/dev/null || { say "the hfs this stage started is no longer running"; rc=99; }
			if inferno_compare "$dir/$backend.json" "utils/inferno-test-kit/results/$backend.json" "$backend" &&
				[ "$rc" != 99 ]; then
				note "Inferno on $backend: PASS (every test as recorded in utils/inferno-test-kit/results/$backend.json)"
			else
				note "Inferno on $backend: FAIL (differs from the recorded results; see $dir/$backend.json)"; ok=1
			fi
		else
			note "Inferno on $backend: FAIL (hfs did not start)"; ok=1
		fi
		stop_hfs
		if [ "$backend" = cassandra ]; then compose_down "$P_CASS" "$C_FILE"; else compose_down "$P_PG" "$PG_FILE"; fi
	done
	return $ok
}

# run_test NAME: a cargo command whose output goes to tests/NAME.log; with
# EXACT, it must run exactly one test.
run_test() {
	local name=$1 exact=$2 log=$out/tests/$1.log rc=0
	shift 2
	say "== $name"
	"$@" >"$log" 2>&1 || rc=$?
	tail -3 "$log"
	if [ "$rc" -eq 0 ] && [ "$exact" = exact ] && ! grep -Eq '^test result: ok\. 1 passed;' "$log"; then
		say "$name did not run exactly one test"; rc=1
	fi
	if [ "$rc" -eq 0 ]; then note "$name: PASS"; else note "$name: FAIL (exit $rc, $log)"; fi
	return $rc
}

stage_tests() {
	local ok=0 url=127.0.0.1:$CASS_PORT container=$P_CASS-cassandra-1 t audit
	fresh_dir "$out/tests"
	say "Building the test binaries the required job builds (about 4 minutes after --demo's build)"
	cargo test --locked -p helios-persistence --features cassandra --test cassandra_tests --test backend_capability_contract --no-run &&
		cargo test --locked -p helios-persistence --features cassandra --lib --no-run &&
		cargo test --locked -p helios-hfs --no-default-features --features R4,cassandra --test cassandra_milestone_a --no-run ||
		{ note "build failed"; return 1; }
	say "Harness tests (no Docker)"
	run_test bench-harness-tests - python3 -I "$repo/docs/Cassandra/benchmark/test_bench.py" || ok=1
	cassandra_fresh || { note "the node did not start"; return 1; }
	schema_check "$out/tests" && note "schema check: PASS" || { note "schema check: FAIL"; ok=1; }
	# The required job's CQL audit log (Step 3's exit criterion): on for every
	# keyspace but the system ones before the tests, checked for a DELETE on
	# resources or resource_versions after them (fmt-clippy-cassandra.yml).
	audit=no
	docker exec -e MAX_HEAP_SIZE=128m "$container" nodetool enableauditlog \
		--excluded-keyspaces system,system_schema,system_auth,system_distributed,system_traces,system_views,system_virtual_schema \
		--included-categories DML,ERROR,PREPARE,DDL --blocking true && audit=yes ||
		{ note "CQL audit log: FAIL (could not turn it on)"; ok=1; }
	run_test persistence-integration - env HFS_TEST_CASSANDRA_URL=$url \
		cargo test -p helios-persistence --features cassandra --test cassandra_tests --test backend_capability_contract || ok=1
	run_test persistence-lib - env HFS_TEST_CASSANDRA_URL=$url HFS_TEST_CASSANDRA_TOMBSTONE_URL=$url \
		cargo test -p helios-persistence --features cassandra --lib -- backends::cassandra --skip "$AT_LIMIT_TEST" || ok=1
	run_test persistence-lib-at-limit-batch exact env HFS_TEST_CASSANDRA_URL=$url \
		cargo test -p helios-persistence --features cassandra --lib -- --exact "$AT_LIMIT_TEST" || ok=1
	for t in milestone_a_create_then_read_through_rest step3_crud_through_rest step6_search_rejections_through_rest \
		step6_scope_rows_through_rest step6_tenant_discovery_through_rest; do
		run_test "$t" exact env HFS_TEST_CASSANDRA_URL=$url \
			cargo test -p helios-hfs --no-default-features --features R4,cassandra --test cassandra_milestone_a -- --exact "$t" || ok=1
	done
	# The job's two report-only steps, which still fail it when a test fails:
	# the boot-time report and the latency report (backend, then REST). Before
	# the sweep and the audit check, so they cover these tests' writes.
	run_test boot_time_report exact env HFS_TEST_CASSANDRA_URL=$url "HFS_TEST_BOOT_REPORT=$out/tests/boot-time" \
		cargo test -p helios-hfs --no-default-features --features R4,cassandra --test cassandra_milestone_a -- \
		--exact boot_time_report --nocapture || ok=1
	run_test cassandra_latency_report exact env HFS_TEST_CASSANDRA_URL=$url "HFS_TEST_LATENCY_REPORT=$out/tests/latency" \
		cargo test -p helios-persistence --features cassandra --test cassandra_tests -- \
		--exact latency_report::cassandra_latency_report --nocapture || ok=1
	run_test rest_latency_report exact env HFS_TEST_CASSANDRA_URL=$url "HFS_TEST_LATENCY_REPORT=$out/tests/latency" \
		cargo test -p helios-hfs --no-default-features --features R4,cassandra --test cassandra_milestone_a -- \
		--exact rest_latency_report --nocapture || ok=1
	run_test post-suite-sweep-and-check exact env HFS_TEST_POST_SUITE_STRICT=1 HFS_TEST_POST_SUITE_URL=$url \
		cargo test -p helios-persistence --features cassandra --lib -- \
		--ignored --exact backends::cassandra::sweeper::post_suite::post_suite_sweep_and_check --nocapture || ok=1
	grep -q '\[post-suite-verdict pass=true\]' "$out/tests/post-suite-sweep-and-check.log" ||
		{ note "post-suite verdict: FAIL (no [post-suite-verdict pass=true])"; ok=1; }
	if [ "$audit" = yes ]; then
		say "== CQL audit log: no DELETE on resources or resource_versions"
		if docker exec -e MAX_HEAP_SIZE=128m "$container" nodetool getauditlog >"$out/tests/getauditlog.txt" &&
			grep -Eq '^enabled[[:space:]]+true' "$out/tests/getauditlog.txt" &&
			docker exec -e MAX_HEAP_SIZE=128m "$container" nodetool disableauditlog &&
			docker exec -e MAX_HEAP_SIZE=256M "$container" /opt/cassandra/tools/bin/auditlogviewer /opt/cassandra/logs/audit |
			gzip >"$out/tests/auditlogviewer.txt.gz" &&
			CI_REPORT_DIR=$out/tests/ci-report python3 .github/scripts/ci-report.py cql-audit cql-audit \
				"CQL audit log: no DELETE on resources or resource_versions" "$out/tests/auditlogviewer.txt.gz" --check \
				>"$out/tests/cql-audit.log" 2>&1; then
			note "CQL audit log: PASS (no DELETE on resources or resource_versions)"
		else
			tail -20 "$out/tests/cql-audit.log" 2>/dev/null
			note "CQL audit log: FAIL ($out/tests/cql-audit.log)"; ok=1
		fi
	fi
	# Last, as in CI: it stops and starts this stage's node.
	run_test readiness_reports_down_while_cassandra_is_stopped exact env HFS_TEST_CASSANDRA_URL=$url \
		HFS_TEST_CASSANDRA_STOPPABLE_CONTAINER=$container \
		cargo test -p helios-hfs --no-default-features --features R4,cassandra --test cassandra_milestone_a -- \
		--exact readiness_reports_down_while_cassandra_is_stopped || ok=1
	compose_down "$P_CASS" "$C_FILE"
	return $ok
}

stage_failure() {
	local dir=$out/failure ok=0 mem room rc
	fresh_dir "$dir"
	mkdir -p "$dir/single"
	cargo_build_hfs_debug || { note "build failed"; return 1; }
	cargo test --locked -p helios-persistence --features cassandra --lib --no-run || { note "build failed"; return 1; }
	track_project "$P_FT" "$C_FILE"
	docker_room 3072 || return 1
	say "Single-node failure tests (roadmap row 8.1): crash tests, rows 4, 13, kill -9, 14 (two variants), 15 (two variants). 23 to 42 minutes on the machines measured."
	rc=0
	FT_CONTAINER=$P_FT-cassandra-1 FT_CQL=127.0.0.1:$FT_CQL_PORT FT_HFS_BIN=$out/bin/hfs-debug \
		FT_HFS_PORT=$FT_HFS_PORT FT_OUT=$dir/single FT_RUN_ID=repro$stamp \
		python3 docs/Cassandra/failure-tests/single/run.py --fresh-node --compose-project "$P_FT" \
		--cql-port "$FT_CQL_PORT" --crash-tests --log "$dir/single/failure-test-log.md" || rc=$?
	compose_down "$P_FT" "$C_FILE"
	if [ "$rc" -eq 0 ]; then note "single-node failure tests: PASS ($dir/single/failure-test-log.md)"; else
		note "single-node failure tests: FAIL (exit $rc, $dir/single/failure-test-log.md)"; ok=1
	fi

	# The three-node rows: 1,700 MiB per node (5,100 MiB) and 2 GiB for hfs in
	# a container (docs/Cassandra/failure-tests/cluster/README.md, "Run").
	mem=$(docker_mem_mib)
	if [ "$cluster" = no ] || { [ "$cluster" = auto ] && [ "${mem:-0}" -lt 12288 ]; }; then
		note "three-node failure tests: SKIP (they need 7,148 MiB of container limits; Docker has ${mem:-?} MiB; run with --cluster where it has 12 GiB or more)"
		return $ok
	fi
	if [ "$os" != Linux ] && docker_desktop; then
		note "three-node failure tests: SKIP (on a Mac hfs runs on the host, and Docker Desktop gives it no route to the nodes; use OrbStack or Linux)"
		return $ok
	fi
	room=7200
	docker_room "$room" || { note "three-node failure tests: FAIL (no room in Docker)"; return 1; }
	mkdir -p "$dir/cluster"
	track_project "$P_CLUSTER" "docker/cassandra/docker-compose.cluster.yml"
	export FT_PROJECT=$P_CLUSTER FT_SUBNET_PREFIX=$CL_SUBNET
	export FT_HOST_PORT_1=$CL_PORT_1 FT_HOST_PORT_2=$CL_PORT_2 FT_HOST_PORT_3=$CL_PORT_3
	export FT_HFS_BIN=$out/bin/hfs-debug FT_HFS_PORT=$CL_HFS_PORT FT_OUT=$dir/cluster FT_RUN_ID=repro$stamp
	# A Linux host has no route to the nodes (rootless Docker): hfs runs in a
	# container. On a Mac, only OrbStack routes them, and hfs runs on the host.
	if [ "$os" = Linux ]; then export FT_HFS_MODE=container; else
		export FT_HFS_MODE=host FT_HFS_LOG=$dir/cluster/hfs.log
	fi
	say "Three-node failure tests (roadmap row 8.3): rows 4, 3, 9, 11 (none, stop, kill) and 12. About 25 minutes."
	rc=0
	bash docs/Cassandra/failure-tests/cluster/cluster.sh up &&
		bash docs/Cassandra/failure-tests/cluster/start-hfs.sh start &&
		bash docs/Cassandra/failure-tests/cluster/run-all.sh "$dir/cluster" || rc=$?
	bash docs/Cassandra/failure-tests/cluster/start-hfs.sh stop || true
	bash docs/Cassandra/failure-tests/cluster/cluster.sh down || true
	if [ "$rc" -eq 0 ]; then note "three-node failure tests: PASS ($dir/cluster/failure-test-log.md)"; else
		note "three-node failure tests: FAIL (exit $rc, $dir/cluster/failure-test-log.md)"; ok=1
	fi
	return $ok
}

# download URL FILE, with retries. Into a part file of this run's own, so two
# runs sharing the cache (a non-Docker stage takes no lock) never write or
# move the same file; the rename is atomic, and the file is checked after.
download() {
	if curl -fL --retry 5 --retry-delay 3 -sS -o "$2.part.$$" "$1" && mv "$2.part.$$" "$2"; then return 0; fi
	rm -f "$2.part.$$"
	return 1
}

stage_datasets() {
	local dir=$cache/datasets f base=https://github.com/$GH_REPO/releases/download/$DATASETS_TAG ok=0
	mkdir -p "$dir"
	for f in patient-observation-10000.ndjson patient-observation-100000.ndjson manifest.json SHA256SUMS; do
		if [ -f "$dir/$f" ] && [ "$f" != SHA256SUMS ] && [ "$f" != manifest.json ]; then
			say "have $f (checked below)"
		else
			say "downloading $f from the release $DATASETS_TAG"
			download "$base/$f" "$dir/$f" || { note "download of $f failed"; return 1; }
		fi
	done
	say "Checking the files against the committed docs/Cassandra/datasets/SHA256SUMS"
	if (cd "$dir" && sha256_check "$repo/docs/Cassandra/datasets/SHA256SUMS"); then
		note "dataset SHA-256: PASS (both files match the committed checksums)"
	else
		note "dataset SHA-256: FAIL"; ok=1
	fi
	cmp -s "$dir/SHA256SUMS" docs/Cassandra/datasets/SHA256SUMS && cmp -s "$dir/manifest.json" docs/Cassandra/datasets/manifest.json &&
		note "release SHA256SUMS and manifest.json: PASS (identical to the committed ones)" ||
		{ note "release SHA256SUMS or manifest.json: FAIL (differs from the committed one)"; ok=1; }
	cp docs/Cassandra/datasets/SHA256SUMS "$out/datasets-SHA256SUMS"
	return $ok
}

stage_datasets_regenerate() {
	local dir=$out/datasets-regenerated
	fresh_dir "$dir"
	say "Regenerating both datasets with Synthea v4.0.0 (pinned by SHA-256) and comparing them with manifest.json. About 1-3 minutes, 2.5 GB of memory, 1.6 GB of scratch."
	if python3 docs/Cassandra/datasets/generate_datasets.py --verify --out-dir "$dir/out" \
		--work-dir "$dir/work" --jar-cache "$cache/synthea"; then
		note "regenerated datasets: PASS (byte-identical to the committed checksums)"
		rm -rf "$dir/work"
	else
		note "regenerated datasets: FAIL"; return 1
	fi
}

# bench.py fetch-k6 verifies the pinned archive's SHA-256 when it downloads
# k6, and returns a binary already in the cache without hashing it. So the
# binary's SHA-256 is recorded right after a verified download, and checked
# on every later use; a cached binary without that record is fetched again.
fetch_k6() {
	local bin sum
	bin=$(python3 docs/Cassandra/benchmark/bench.py fetch-k6 --dest "$cache/k6" | tail -1)
	[ -x "$bin" ] || return 1
	if [ -f "$bin.sha256" ]; then
		sum=$(sha256 "$bin" | awk '{print $1}')
		[ "$sum" = "$(cat "$bin.sha256")" ] && { echo "$bin"; return 0; }
		say "the cached $bin differs from the SHA-256 recorded at its download; fetching it again" >&2
	fi
	case "$bin" in "$cache"/k6/*/k6) rm -rf "$(dirname "$bin")" ;; *) return 1 ;; esac
	bin=$(python3 docs/Cassandra/benchmark/bench.py fetch-k6 --dest "$cache/k6" | tail -1)
	[ -x "$bin" ] || return 1
	sha256 "$bin" | awk '{print $1}' >"$bin.sha256"
	echo "$bin"
}

stage_bench_smoke() {
	local dir=$out/bench-smoke k6 ok=0 backend project rc
	fresh_dir "$dir"
	if ! (cd "$cache/datasets" 2>/dev/null && sha256_check "$repo/docs/Cassandra/datasets/SHA256SUMS" >/dev/null 2>&1); then
		say "The smoke run needs the datasets: running the datasets stage first."
		stage_datasets || return 1
	fi
	cargo_build_hfs_release || { note "build failed"; return 1; }
	k6=$(fetch_k6) || { note "k6 could not be fetched or did not match its recorded SHA-256"; return 1; }
	say "k6: $k6"
	for backend in postgres cassandra; do
		if [ "$backend" = cassandra ]; then project=$P_BENCH_CASS; track_project "$project" "$C_FILE"; else
			project=$P_BENCH_PG; track_project "$project" "$PG_FILE"
		fi
		docker_room 3072 || { ok=1; continue; }
		say "Smoke run on $backend: create and read, concurrency 8, 10,000 resources, 2 runs of 20 s at 50 requests/s, the 3 GiB profile. Not for any report."
		python3 docs/Cassandra/benchmark/bench.py run --backend "$backend" $([ "$backend" = postgres ] && echo --baseline on) \
			--profile 3g --ops create,read --concurrency 8 --sizes 10000 --runs 2 --duration 20 --warmup 5 --rate 50 \
			--project "$project" --db-port "$BENCH_DB_PORT" --hfs-port "$BENCH_HFS_PORT" \
			--hfs-bin "$out/bin/hfs-release" --build-profile release --label reproduce-smoke \
			--k6 "$k6" --dataset-dir "$cache/datasets" --out "$dir" || {
			# 130: bench.py was interrupted and cleaned up; stop, as for Ctrl-C.
			rc=$?; [ "$rc" -eq 130 ] && exit 130; ok=1
		}
	done
	python3 - "$dir/runs.csv" <<'PY' || ok=1
import collections, csv, sys
rows = list(csv.DictReader(open(sys.argv[1])))
by = collections.Counter((r["backend"], r["status"]) for r in rows)
for (backend, status), n in sorted(by.items()):
    print(f"  {backend}: {n} runs {status}")
okrows = [r for r in rows if r["status"] == "ok"]
for r in okrows:
    print(f"  {r['backend']} {r['op']} run {r['run']}: {float(r['ok_rps']):.1f} 2xx/s, p95 {float(r['p95_ok_ms']):.1f} ms, dropped {r['drop_pct']} %")
backends = {r["backend"] for r in okrows}
sys.exit(0 if len(okrows) == 8 and len(rows) == 8 and len(backends) == 2 else 1)
PY
	if [ "$ok" -eq 0 ]; then note "smoke benchmark: PASS (8 of 8 runs ok, $dir/runs.csv)"; else note "smoke benchmark: FAIL ($dir)"; fi
	return $ok
}

stage_bench_full() {
	local k6=\$K6 data=$cache/datasets o=\$HOME/hfs-bench/report
	cat <<EOF
The full Step 8 benchmark is not run by this script: the harness README estimates about
17 hours on one machine (docs/Cassandra/benchmark/README.md, "Running the
full matrix"), plus B2, B3 and the named cases. Step 8 ran it on one Linux machine
(AMD Ryzen 7 5800X, 62.7 GiB, Debian 13) with nothing else in Docker, each
database held to 4 CPUs and 5 GiB (ADR-aacruzgon-0002, 0120, 0122). Laptop
numbers never go in the report. To run it, from this checkout:

  cargo build --locked --release -p helios-hfs --features cassandra,postgres
  HFS_BIN=\$(cargo metadata --format-version 1 --no-deps | python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')/release/hfs
  K6=\$(python3 docs/Cassandra/benchmark/bench.py fetch-k6 --dest $cache/k6 | tail -1)
  $0 --datasets        # or: python3 docs/Cassandra/datasets/generate_datasets.py --out-dir $data
  python3 docs/Cassandra/benchmark/bench.py overnight --hours 20 --hfs-bin "\$HFS_BIN" --dataset-dir $data --k6 "$k6" --out $o

or the matrix's legs one by one, with the committed rates.json:

  python3 docs/Cassandra/benchmark/bench.py run --backend cassandra --hfs-bin "\$HFS_BIN" --k6 "$k6" --dataset-dir $data --out $o/matrix
  python3 docs/Cassandra/benchmark/bench.py run --backend postgres --baseline on --hfs-bin "\$HFS_BIN" --k6 "$k6" --dataset-dir $data --out $o/matrix
  python3 docs/Cassandra/benchmark/bench.py run --backend postgres --baseline off --ops create,update --hfs-bin "\$HFS_BIN" --k6 "$k6" --dataset-dir $data --out $o/matrix

The exact command of every part Step 8 ran (the three repetitions, B2, B3,
LWT steady state and the named cases) is in the README inside the release
$RESULTS_TAG ($RESULTS_ASSET); --results downloads it.
EOF
	note "full benchmark: PRINTED (commands above; not run)"
}

stage_results() {
	local dir=$out/results dl=$cache/results tree ok=0 same=0 differ=0 absent=0 f rel
	mkdir -p "$dir/regen/matrix" "$dl"
	for f in "$RESULTS_ASSET" SHA256SUMS; do
		if [ -f "$dl/$f" ] && [ "$f" != SHA256SUMS ]; then say "have $f (checked below)"; else
			say "downloading $f from the release $RESULTS_TAG"
			download "https://github.com/$GH_REPO/releases/download/$RESULTS_TAG/$f" "$dl/$f" || { note "download of $f failed"; return 1; }
		fi
	done
	# Against the digest pinned in this script, not only the release's own
	# SHA256SUMS, which a replaced release would replace too.
	f=$(sha256 "$dl/$RESULTS_ASSET" | awk '{print $1}')
	if [ "$f" = "$RESULTS_SHA256" ] && grep -q "^$RESULTS_SHA256  $RESULTS_ASSET\$" "$dl/SHA256SUMS"; then
		note "results archive SHA-256: PASS (the pinned $(echo "$RESULTS_SHA256" | cut -c1-12)…, also in the release's SHA256SUMS)"
	else
		note "results archive SHA-256: FAIL (got $f, pinned $RESULTS_SHA256)"; return 1
	fi
	rm -rf "$dir/release"
	mkdir -p "$dir/release"
	tar -xzf "$dl/$RESULTS_ASSET" -C "$dir/release" || { note "the archive did not extract"; return 1; }
	tree=$(find "$dir/release" -mindepth 1 -maxdepth 1 -type d | head -1)
	say "Extracted to $tree"

	# The committed CSVs and environment records are the archive's own files.
	say "Comparing the committed $RESULTS_DIR with the archive, file by file"
	while IFS= read -r rel; do
		case "$rel" in README.md | nodetool-summary.csv | matrix/cells-by-repetition.csv | tools/*) continue ;; esac
		if [ ! -f "$tree/$rel" ]; then absent=$((absent + 1)); say "  not in the archive: $rel"
		elif cmp -s "$RESULTS_DIR/$rel" "$tree/$rel"; then same=$((same + 1))
		else differ=$((differ + 1)); say "  differs: $rel"; fi
	done < <(cd "$RESULTS_DIR" && find . -type f | sed 's|^\./||' | LC_ALL=C sort)
	if [ "$differ" -eq 0 ] && [ "$absent" -eq 0 ] && [ "$same" -gt 0 ]; then
		note "committed CSVs and environment records: PASS ($same files identical to the archive's)"
	else
		note "committed CSVs and environment records: FAIL ($same identical, $differ different, $absent not in the archive)"; ok=1
	fi

	# The two tables made in the repository, regenerated with its tools/.
	cp "$RESULTS_DIR/matrix/runs.csv" "$dir/regen/matrix/runs.csv"
	python3 -I "$RESULTS_DIR/tools/cells_by_repetition.py" "$dir/regen" &&
		cmp "$dir/regen/matrix/cells-by-repetition.csv" "$RESULTS_DIR/matrix/cells-by-repetition.csv" &&
		note "matrix/cells-by-repetition.csv regenerated: PASS (byte-identical)" ||
		{ note "matrix/cells-by-repetition.csv regenerated: FAIL"; ok=1; }
	python3 -I "$RESULTS_DIR/tools/nodetool_summary.py" "$tree" >"$dir/regen/nodetool-summary.csv" &&
		cmp "$dir/regen/nodetool-summary.csv" "$RESULTS_DIR/nodetool-summary.csv" &&
		note "nodetool-summary.csv regenerated from the archive: PASS (byte-identical, $(($(wc -l <"$dir/regen/nodetool-summary.csv") - 1)) rows)" ||
		{ note "nodetool-summary.csv regenerated from the archive: FAIL"; ok=1; }

	# The headline figures the report and the slides read: per cell, the mean of
	# the three runs' p95 of 2xx responses and their 2xx throughput.
	python3 - "$dir/regen/matrix/cells-by-repetition.csv" "$dir/cell-means.md" <<'PY' || ok=1
import csv, sys
rows = list(csv.DictReader(open(sys.argv[1])))
lines = ["| backend | size | op | concurrency | p95 of 2xx, mean of 3 runs (ms) | 2xx/s, mean of 3 runs |",
         "| --- | ---: | --- | ---: | ---: | ---: |"]
for r in rows:
    lines.append(f"| {r['backend']} | {r['size']} | {r['op']} | {r['concurrency']} | "
                 f"{float(r['p95_ok_ms_mean_of_per_run_values']):.2f} | {float(r['ok_rps_mean_of_per_run_values']):.1f} |")
with open(sys.argv[2], "w") as f:
    f.write("\n".join(lines) + "\n")
print(f"  {len(rows)} cells written to {sys.argv[2]}")
sys.exit(0 if len(rows) == 84 else 1)
PY
	return $ok
}

# --- run ---------------------------------------------------------------------

hr
say "reproduce.sh: $(printf '%s ' "${stages[@]}")"
say "repository $repo"
say "output     $out"
check_prerequisites
print_resources
if [ ${#missing[@]} -gt 0 ]; then
	hr
	say "Missing prerequisites; install them and run again (nothing was started):"
	for m in "${missing[@]}"; do say "  - $m"; done
	exit 2
fi
say "Prerequisites: all present."

# The lock (see main_exit): a second run with a Docker stage stops here, before
# it resets or removes anything or writes environment.json. It is a flock(2)
# lock on the open file description of fd 9, taken by python3 and kept by this
# shell's fd 9, so the kernel releases it when this run exits, however it
# exits: there is no stale lock to detect or take over. The stages' subshells
# close fd 9.
[ "$check_only" = yes ] || for s in "${stages[@]}"; do
	case "$(stage_needs "$s")" in docker*) ;; *) continue ;; esac
	if ! { exec 9>>"$lock"; } 2>/dev/null ||
		! python3 -c 'import fcntl; fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)' 2>/dev/null; then
		say "Another reproduce.sh run ($(cat "$lock.owner" 2>/dev/null || echo "owner unknown")) is using Docker, or $lock cannot be opened."
		say "Its databases have the same names as this run's; run again when it has finished."
		remove_images=no
		exit 2
	fi
	echo "pid $$, output $out" >"$lock.owner"
	lock_held=yes
	snapshot_images
	break
done
BASH_VERSION_STR=$BASH_VERSION record_environment | sed 's/^/Environment: /'
[ "${PIPESTATUS[0]}" -eq 0 ] || { say "could not write $out/environment.json"; exit 2; }
say "Environment record: $out/environment.json"
[ "$check_only" = yes ] && exit 0


results=()
overall=0
for stage in "${stages[@]}"; do
	hr
	say "STAGE $stage   (log: $out/logs/$stage.log)"
	hr
	: >"$out/logs/$stage.notes"
	t0=$(now)
	fn=stage_$(echo "$stage" | tr - _)
	(
		exec 9>&-  # the lock stays with the main shell, not with what a stage starts
		trap 'stop_hfs; cleanup_all' EXIT
		# A command that handles SIGINT itself and exits (bench.py returns
		# 130) would otherwise leave this subshell running the rest of the
		# stage: stop here, so the EXIT trap cleans up.
		trap 'exit 130' INT TERM
		"$fn"
	) 2>&1 | tee "$out/logs/$stage.log"
	pst=("${PIPESTATUS[@]}")
	rc=${pst[0]}
	# 130: interrupted; 141: the subshell wrote to a tee that Ctrl-C had
	# killed. Either way the run stops here, and main_exit cleans up.
	if [ "$rc" -eq 130 ] || [ "$rc" -eq 141 ]; then
		echo
		echo "Interrupted during $stage: stopping hfs and removing the hfs-repro-* containers"
		exit 130
	fi
	# The stage's log is part of its record: a log tee could not write fails it.
	if [ "${pst[1]}" -ne 0 ]; then
		say "could not write $out/logs/$stage.log (tee exited ${pst[1]})"
		rc=1
	fi
	secs=$(($(now) - t0))
	case "$stage" in bench-full) if [ "$rc" -eq 0 ]; then status=PRINTED; else status=FAIL; overall=1; fi ;; *) if [ "$rc" -eq 0 ]; then status=PASS; else status=FAIL; overall=1; fi ;; esac
	results+=("$stage|$status|$secs")
	say "STAGE $stage: $status in $((secs / 60)) min $((secs % 60)) s"
done

hr
say "SUMMARY ($out/summary.md)"
{
	echo "# reproduce.sh summary"
	echo
	echo "Commit \`$(git rev-parse HEAD)\`, started $stamp. Environment: \`environment.json\`."
	echo
	echo "| Stage | Result | Time | Details |"
	echo "| --- | --- | ---: | --- |"
	for r in "${results[@]}"; do
		IFS='|' read -r s st secs <<<"$r"
		details=$(sed 's/|/\\|/g' "$out/logs/$s.notes" 2>/dev/null | paste -sd ';' - | sed 's/;/; /g')
		echo "| $s | $st | $((secs / 60)) min $((secs % 60)) s | $details |"
	done
} >"$out/summary.md" || { say "could not write $out/summary.md"; overall=1; }
python3 - "$out/summary.json" "${results[@]}" <<'PY' || { say "could not write $out/summary.json"; overall=1; }
import json, sys
with open(sys.argv[1], "w") as f:
    json.dump([dict(zip(("stage", "result", "seconds"), (s, r, int(t)))) for s, r, t in (x.split("|") for x in sys.argv[2:])],
              f, indent=2)
PY
for r in "${results[@]}"; do
	IFS='|' read -r s st secs <<<"$r"
	printf '  %-20s %-8s %4d min %2d s\n' "$s" "$st" $((secs / 60)) $((secs % 60))
	sed 's/^/      /' "$out/logs/$s.notes" 2>/dev/null
done
exit $overall
