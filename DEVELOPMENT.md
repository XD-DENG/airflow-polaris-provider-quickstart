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

Integration tests run against a real Polaris server in Docker:

```bash
docker compose -f tests/integration/apache/polaris/docker-compose.yml up -d --wait
POLARIS_INTEGRATION_URL=http://localhost:8181 .venv/bin/pytest tests/integration
docker compose -f tests/integration/apache/polaris/docker-compose.yml down
```

They are skipped unless `POLARIS_INTEGRATION_URL` is set.

The compose file bootstraps realm `POLARIS` with `root` / `s3cr3t`; the test module docstring
lists the variables that override them.

The example DAGs in `tests/system/` are Airflow system tests: they import `tests_common`, which
only exists in the Airflow tree, and run there against a live Polaris.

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
| `tests/standalone_fixtures.py` (and the fallback in `tests/conftest.py`) | `tests_common.pytest_plugin` |
| `quickstart/` (Polaris quickstart + Airflow with this provider, demo DAGs) | None: a local demo |
| `tests/integration/apache/polaris/docker-compose.yml` | `scripts/ci/docker-compose/integration-polaris.yml` (Breeze integration) |
