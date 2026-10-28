#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Starts the Polaris quickstart and Airflow, and gives Airflow the credentials of the quickstart's
# `quickstart_user` principal.
#
# Upstream's setup step (the `polaris-setup` service) creates `quickstart_user` with a random
# secret and only prints it to its log; Polaris itself never returns a secret again. So this
# script starts the Polaris services first, reads the credentials from that log, and passes them
# to the Airflow service, which stores them in the `polaris_quickstart_user` connection.
#
# `./start.sh --with-spark` also starts the optional Spark add-on (docker-compose.spark.yml).
set -euo pipefail

cd "$(dirname "$0")"

files=(-f docker-compose.yml -f docker-compose.airflow.yml)
if [[ "${1:-}" == "--with-spark" ]]; then
  files+=(-f docker-compose.spark.yml)
elif [[ $# -gt 0 ]]; then
  echo "Usage: $0 [--with-spark]" >&2
  exit 2
fi

compose() {
  docker compose -p polaris-quickstart "${files[@]}" "$@"
}

echo "Starting Polaris and running its setup..."
compose up -d --wait polaris-setup

# The block printed by upstream's setup script:
#   User credentials:
#     Client ID:     <id>
#     Client Secret: <secret>
# If the setup ran more than once, the last block is the current one.
credentials="$(compose logs --no-log-prefix polaris-setup | sed -n '/^User credentials:/,/Client Secret:/p')"
QUICKSTART_USER_CLIENT_ID="$(awk '/Client ID:/ {value = $3} END {print value}' <<< "$credentials")"
QUICKSTART_USER_CLIENT_SECRET="$(awk '/Client Secret:/ {value = $3} END {print value}' <<< "$credentials")"
if [[ -z "$QUICKSTART_USER_CLIENT_ID" || -z "$QUICKSTART_USER_CLIENT_SECRET" ]]; then
  echo "Could not find quickstart_user's credentials in the polaris-setup log." >&2
  echo "Check it with: docker compose -p polaris-quickstart logs polaris-setup" >&2
  exit 1
fi
echo "Found quickstart_user's credentials (client ID $QUICKSTART_USER_CLIENT_ID)."
export QUICKSTART_USER_CLIENT_ID QUICKSTART_USER_CLIENT_SECRET

echo "Starting Airflow..."
compose up -d --build --wait

echo
echo "Airflow:        http://localhost:8080"
echo "Polaris APIs:   http://localhost:8181"
echo "RustFS console: http://localhost:9001"
if [[ "${1:-}" == "--with-spark" ]]; then
  echo "Spark UI:       http://localhost:4040"
fi
