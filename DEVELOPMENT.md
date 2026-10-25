# Developing this provider outside the Airflow tree

This repository holds `apache-airflow-providers-apache-polaris` with the same layout it will
have at `providers/apache/polaris/` in [apache/airflow](https://github.com/apache/airflow).
Everything except the files listed under *Standalone-only files* is meant to be copied there
unchanged.

## Setup

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python --no-sources --override dev/overrides.txt \
    -e . "pyiceberg>=0.12.0" pytest ruff mypy coverage types-requests types-PyYAML
```

- `--no-sources` skips the `tool.uv.sources` workspace entries, which only resolve inside the
  Airflow monorepo.
- `--override dev/overrides.txt` installs `apache-polaris==1.8.0`. The provider requires
  `>=1.9.0`, the first release expected to carry the upstream dependency-range fix (drop the
  unused `boto3` pin, widen `pydantic`). Remove the override once 1.9.0 is on PyPI.

## Checks

```bash
.venv/bin/python dev/generate_provider_info.py --check   # provider.yaml schema + generated file
.venv/bin/ruff check . && .venv/bin/ruff format --check .
.venv/bin/mypy src
.venv/bin/pytest                    # unit tests (see pytest.ini)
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

`quickstart/` runs the upstream Polaris quickstart plus Airflow 3.3.2 with this provider and two
demo DAGs; see `quickstart/README.md`.

## Standalone-only files

Not copied into the Airflow tree (Airflow has its own equivalents):

| File | Airflow equivalent |
|---|---|
| `DEVELOPMENT.md`, `STATUS.md`, `ruff.toml` (copied from Airflow's root config), `mypy.ini`, `pytest.ini`, `.gitignore` | Root config and contributing docs |
| `dev/generate_provider_info.py` | Breeze / prek `update-providers-dependencies` |
| `dev/overrides.txt` | Not needed once `apache-polaris` 1.9.0 is released |
| `dev/shims/tests_common/` | Airflow's `devel-common` (`tests_common`) |
| `quickstart/` (Polaris quickstart + Airflow with this provider, demo DAGs) | None: a local demo |
| `dev/integration/integration-polaris.yml` | Copy to `scripts/ci/docker-compose/integration-polaris.yml` (Breeze integration) |
| `dev/integration/docker-compose.yml` | None: runs that integration's `polaris` service standalone |
