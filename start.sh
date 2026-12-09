#!/usr/bin/env bash
# Starts the Polaris quickstart, Spark and Airflow, and gives Airflow and Spark the credentials of
# the quickstart's `quickstart_user` principal.
#
# Upstream's setup step (the `polaris-setup` service) creates `quickstart_user` with a random
# secret and only prints it to its log; Polaris itself never returns a secret again. So this
# script starts the Polaris services first, reads the credentials from that log, and passes them
# to the Airflow service, which stores them in the `polaris_quickstart_user` connection, and to
# the Spark service, which logs in to Polaris with them.
set -euo pipefail

cd "$(dirname "$0")"

if [[ $# -gt 0 ]]; then
  echo "Usage: $0" >&2
  exit 2
fi

compose() {
  docker compose -p polaris-quickstart -f docker-compose.yml -f docker-compose.airflow.yml "$@"
}

echo "Starting Polaris and running its setup..."
compose up -d --wait polaris-setup

# Upstream's setup script prints this block each time its container starts:
#   User credentials:
#     Client ID:     <id>
#     Client Secret: <secret>
# Only the block from the container's latest start is valid: Polaris keeps its data in memory, so
# every restart creates quickstart_user again with a new secret. The container reports healthy as
# soon as a marker file exists, and that file survives `stop`, so after a restart it can report
# healthy before the new block is printed. So read only the log written since the latest start,
# and wait for the block to appear there.
setup_started="$(docker inspect --format '{{.State.StartedAt}}' "$(compose ps -q polaris-setup)")"
QUICKSTART_USER_CLIENT_ID=""
QUICKSTART_USER_CLIENT_SECRET=""
for _ in $(seq 60); do
  credentials="$(compose logs --no-log-prefix --since "$setup_started" polaris-setup \
    | sed -n '/^User credentials:/,/Client Secret:/p')"
  QUICKSTART_USER_CLIENT_ID="$(awk '/Client ID:/ {value = $3} END {print value}' <<< "$credentials")"
  QUICKSTART_USER_CLIENT_SECRET="$(awk '/Client Secret:/ {value = $3} END {print value}' <<< "$credentials")"
  if [[ -n "$QUICKSTART_USER_CLIENT_ID" && -n "$QUICKSTART_USER_CLIENT_SECRET" ]]; then
    break
  fi
  sleep 2
done
if [[ -z "$QUICKSTART_USER_CLIENT_ID" || -z "$QUICKSTART_USER_CLIENT_SECRET" ]]; then
  echo "Could not find quickstart_user's credentials in the polaris-setup log within 2 minutes." >&2
  echo "Check it with: docker compose -p polaris-quickstart logs polaris-setup" >&2
  exit 1
fi
echo "Found quickstart_user's credentials (client ID $QUICKSTART_USER_CLIENT_ID)."
export QUICKSTART_USER_CLIENT_ID QUICKSTART_USER_CLIENT_SECRET

echo "Starting Spark and Airflow..."
compose up -d --build --wait

echo
echo "Airflow:        http://localhost:8080 (no login)"
echo "Polaris APIs:   http://localhost:8181/api/catalog/v1, http://localhost:8181/api/management/v1 (base URLs for API clients)"
echo "RustFS console: http://localhost:9001 (polaris_root / polaris_pass)"
echo "Spark UI:       http://localhost:4040"
