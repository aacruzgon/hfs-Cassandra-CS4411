#!/bin/sh
# Run the kit.
#
#   ./run.sh                          the Inferno UI on http://localhost:${INFERNO_UI_PORT:-4580}
#   ./run.sh execute URL [OUT.json]   headless: every group against the HFS at URL,
#                                     results JSON to OUT.json (default results.json)
#   ./run.sh execute URL OUT.json -g 1 4      only those groups: one -g with every
#                                     short id after it (a repeated -g keeps only the last)
#
# Headless runs `inferno execute` in one container on the host's network,
# so URL is the address HFS answers on from this machine, for example
# http://127.0.0.1:58080, and HFS_BASE_URL must equal it: the paging test
# follows the `next` links HFS builds from HFS_BASE_URL. The exit status is
# inferno execute's: 0 when every test passed, 3 when one failed.
set -eu
cd "$(dirname "$0")"

if [ "${1:-}" != execute ]; then
  docker compose build
  exec docker compose up
fi

shift
url=${1:?usage: ./run.sh execute URL [OUT.json] [inferno execute options]}
out=${2:-results.json}
[ $# -ge 2 ] && shift 2 || shift 1

docker image inspect hfs-inferno-kit:local > /dev/null 2>&1 || docker compose build inferno
status=0
docker run --rm --network host --memory 768m --memory-swap 768m \
  -e APP_ENV=production \
  hfs-inferno-kit:local \
  bundle exec inferno execute --suite hfs_cassandra --inputs "url:$url" --outputter json "$@" \
  > "$out" || status=$?
echo "inferno execute exited $status; results in $out" >&2
exit "$status"
