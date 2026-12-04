#!/bin/sh
# Build the kit's image and prepare the UI's database. Run once, and again
# after a change to the kit (roadmap section 11: "its setup.sh and run.sh").
set -eu
cd "$(dirname "$0")"
docker compose pull nginx redis
docker compose build
docker compose run --rm --no-deps inferno bundle exec inferno migrate
