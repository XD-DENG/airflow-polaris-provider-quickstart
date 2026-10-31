<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
-->

# Developing this provider outside the Airflow tree

This repository holds `apache-airflow-providers-apache-polaris` with the same layout it will
have at `providers/apache/polaris/` in [apache/airflow](https://github.com/apache/airflow).
Everything except the files listed under *Standalone-only files* is meant to be copied there
unchanged.

## Setup

Needs [uv](https://docs.astral.sh/uv/) and Python 3.11 or later; integration and system tests and
the quickstart also need Docker with Compose v2.

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python --no-sources --override dev/overrides.txt \
    -e ".[iceberg]" pytest time-machine ruff mypy coverage types-requests types-PyYAML \
    apache-airflow-providers-apache-spark  # only for the Spark add-on's Dag import check
```

- `--no-sources` skips the `tool.uv.sources` workspace entries, which only resolve inside the
  Airflow monorepo.
- `--override dev/overrides.txt` installs `apache-polaris==1.8.0`. The provider requires
  `>=1.9.0`, the first release expected to carry the upstream dependency-range fixes (the unused
  `boto3` pin dropped in apache/polaris#5926, and `pydantic` widened to `>=2.12.0,<3` in
  apache/polaris#5947, still open). Remove the override once 1.9.0 is on PyPI.

## Checks

```bash
.venv/bin/python dev/generate_provider_info.py --check   # provider.yaml schema + generated file
.venv/bin/ruff check . && .venv/bin/ruff format --check .
.venv/bin/mypy src
.venv/bin/pytest                    # unit tests and the quickstart Dag import check (see pytest.ini)
.venv/bin/coverage run --source=src -m pytest -p no:cov && .venv/bin/coverage report
```

### Tests

`tests/` is laid out exactly as `providers/apache/polaris/tests/` in the Airflow tree and is
copied there unchanged: `tests/conftest.py` is Airflow's one-liner
(`pytest_plugins = "tests_common.pytest_plugin"`), every source module has its
`tests/unit/.../test_<module>.py` (as `test_project_structure.py` requires), and tests import
helpers from `tests_common` as in Airflow. Outside the Airflow tree, `pytest.ini` puts
`dev/shims` on the path, a minimal `tests_common` providing just what these tests use.

Integration tests (`tests/integration`, marked `integration("polaris")`) run against a real
Polaris. As in Airflow, they are skipped unless `INTEGRATION_POLARIS=true`:

```bash
docker compose -f dev/integration/docker-compose.yml up -d --wait
INTEGRATION_POLARIS=true POLARIS_INTEGRATION_URL=http://localhost:8181 .venv/bin/pytest tests/integration
```

System tests (`tests/system`, the example Dags) run with `dag.test()` against the same server and
need a metadata database:

```bash
export AIRFLOW_HOME=$(mktemp -d) && .venv/bin/airflow db migrate
AIRFLOW_CONN_POLARIS_DEFAULT='{"conn_type": "polaris", "host": "http://localhost:8181", "login": "root", "password": "s3cr3t", "extra": {"realm": "POLARIS"}}' \
    .venv/bin/pytest tests/system
docker compose -f dev/integration/docker-compose.yml down
```

The server bootstraps realm `POLARIS` with `root` / `s3cr3t`. Its port 8181 is also the
quickstart's, so stop one before starting the other.

## Quickstart

`quickstart/` runs the upstream Polaris quickstart plus Airflow 3.3.2 with this provider and six
demo Dags, and an optional Spark add-on that runs the table maintenance for real; see
`quickstart/README.md`.

## Design notes

Decisions a reviewer may wonder about, and why the code looks the way it does.

### Minimum Airflow version

`apache-airflow>=3.1.1` is the oldest version whose constraints the Polaris SDK installs with.
Airflow 3.0.0 to 3.1.0 pin PyYAML 6.0.2, below the SDK's `PyYAML>=6.0.3`. From 3.1.1 on, the
constraints pin pydantic 2.12.3 or later, inside the SDK's range once apache/polaris#5947 is
released.

### Scope

The provider manages everything a Polaris catalog defines: catalogs, principals, principal and
catalog roles, grants, namespaces, table definitions, policies and notifications, plus helpers
that configure pyiceberg, Spark and Trino with the connection's auth. It never reads or writes
table data; that stays with pyiceberg and the engines. Deliberately left out:

| Not included | Why |
|---|---|
| Generic-table operators | Generic tables are still beta in Polaris |
| Returning a new principal's client secret, and a rotate-credentials operator | The provider never hands secrets to task code, XCom or logs. `PolarisCreatePrincipalOperator` masks and discards the secret Polaris returns, and a rotation would leave a new secret nobody can read. The docs say how to issue credentials out of band |

The RBAC operators are split by level (`PolarisAssignPrincipalRoleOperator`,
`PolarisAssignCatalogRoleOperator`, ...) because the two levels take different arguments, and
every create/assign/grant operator has a matching delete/revoke one for teardown.

### Behaviour

- **Fail fast:** operators turn errors a retry cannot fix (connection config, invalid
  arguments, rejected credentials, 400, 403, 404, "already exists") into
  `AirflowFailException`, so the task's retries are not spent; transient errors keep them.
  `PolarisError.retryable` exposes the same classification to code using the hooks.
- **pyiceberg auth:** for `internal` connections, `get_iceberg_catalog()` uses pyiceberg's
  `credential` flow, not its newer `auth: oauth2` block, which requests tokens without the
  catalog session's headers: the realm header would not reach Polaris's token endpoint.

### Maintenance SQL

Polaris's policy schemas leave the settings of each maintenance type to a free-form `config`.
`utils/maintenance.py` maps the keys from Polaris's schema examples to Iceberg Spark procedure
arguments, passes a few same-named arguments through, and treats hyphenated compaction keys as
Iceberg rewrite options; anything else is dropped (or raises with `strict=True`). Iceberg's
`CALL` accepts only literals, so ages become UTC timestamps when the SQL is built. All generated
statements were run on Spark 3.5 with Iceberg 1.10, and on Spark 4.1 with Iceberg 1.11 (the
quickstart's Spark add-on), against the quickstart's Polaris.

### Upstream workarounds

Each is covered by unit and integration tests. Remove the workaround once the fix is released.

- **SDK drops `spec-id` and `order-id`** from create-table requests (read-only in the Iceberg
  OpenAPI spec), but Polaris requires them; partitioned or sorted tables failed with a bare HTTP
  400.
- **SDK models reject Iceberg v3 field defaults** (`initial-default`, `write-default`), in
  requests and in responses, although Polaris accepts them.
- **SDK models drop the connection details of federated catalogs** (`remoteCatalogName`,
  authentication parameters).
- **SDK cannot build `TableUpdate` / `TableRequirement` from dicts** (subtype fields are lost).
- **Polaris 1.8 answers 409 "Concurrent modification"** to a namespace properties request that
  both sets and removes keys, after applying only the updates.

So create-table and catalog bodies are sent as given (`_Verbatim*Request`), table responses are
read as Iceberg REST JSON (`_call_json`; the table methods return dicts), table commits build the
concrete update models, and namespace updates and removals go in two requests.

### Not verified yet

- The docs were checked with docutils, not a Sphinx build in the Airflow tree.
- The provider requires `apache-polaris>=1.9.0`, which is not released; everything here runs
  against 1.8.0 (`dev/overrides.txt`).

### Later

- A Trino counterpart to `to_spark_sql`, and an access-as-code operator.

## Standalone-only files

Not copied into the Airflow tree (Airflow has its own equivalents):

| File | Airflow equivalent |
|---|---|
| `DEVELOPMENT.md`, `ruff.toml` (copied from Airflow's root config), `mypy.ini`, `pytest.ini`, `.gitignore` | Root config and contributing docs |
| `dev/generate_provider_info.py` | Breeze / prek `update-providers-dependencies` |
| `dev/overrides.txt` | Not needed once `apache-polaris` 1.9.0 is released |
| `dev/shims/tests_common/` | Airflow's `devel-common` (`tests_common`) |
| `quickstart/` (Polaris quickstart + Airflow with this provider, demo Dags) | None: a local demo |
| `dev/integration/integration-polaris.yml` | Copy to `scripts/ci/docker-compose/integration-polaris.yml` (Breeze integration) |
| `dev/integration/docker-compose.yml` | None: runs that integration's `polaris` service standalone |
| The pre-release note at the top of `README.rst` | None: Breeze regenerates `README.rst` |

## Moving into the Airflow tree

Besides copying the provider to `providers/apache/polaris/`, a new provider touches files outside
its directory. Recent new providers (Modal, DuckDB, Apache Arrow) did the same:

- Register the Breeze integration: add `polaris` to `TESTABLE_PROVIDERS_INTEGRATIONS` and
  `"polaris": "apache.polaris"` to `TESTABLE_PROVIDERS_INTEGRATION_OWNERS` in
  `dev/breeze/src/airflow_breeze/global_constants.py`, copy
  `dev/integration/integration-polaris.yml` to `scripts/ci/docker-compose/`, then regenerate the
  integrations table in `contributing-docs/testing/integration_tests.rst` and the Breeze command
  images (`breeze setup regenerate-command-images`).
- Let prek regenerate or update: the root `pyproject.toml` (`update-pyproject-toml`),
  `scripts/ci/docker-compose/remove-sources.yml` and `tests-sources.yml`
  (`generate-volumes-for-sources`), `uv.lock`, and the provider's own `pyproject.toml`,
  `README.rst` and generated part of `docs/index.rst` (`update-providers-build-files`).
- Add the provider to `.github/boring-cyborg.yml`, `.github/ISSUE_TEMPLATE/1-airflow_bug_report.yml`,
  `.github/CODEOWNERS` and `airflow-core/docs/extra-packages-ref.rst`.
- Add an integration logo (`docs/integration-logos/apache-polaris.png`, referenced as `logo:` in
  `provider.yaml`) and `docs/.latest-doc-only-change.txt`.
- Run `breeze build-docs apache.polaris --spellcheck-only` and add new words to
  `docs/spelling_wordlist.txt`.
- `uv lock` cannot resolve until `apache-polaris` 1.9.0 is on PyPI, so keep the pull request a
  draft until then.
