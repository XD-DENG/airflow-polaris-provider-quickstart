# Quickstart: Apache Airflow with the Apache Polaris provider

> [!IMPORTANT]
> This is an **unofficial demo** for learning and trying things out. It is not a project of, or
> endorsed by, the Apache Software Foundation, and it is not meant for production use.

A local playground for `apache-airflow-providers-apache-polaris`, the Apache Airflow provider for
[Apache Polaris](https://polaris.apache.org/), an open-source Apache Iceberg REST catalog.
One command starts:

- the [Apache Polaris quickstart](https://polaris.apache.org/guides/quickstart/): Polaris and
  RustFS (S3 storage), with a catalog, a principal and roles created for you;
- a Spark Connect server with Iceberg;
- Airflow 3.3.2 with the provider installed, three connections and six demo Dags.

The provider is not on PyPI yet. It is proposed in
[apache/airflow#77188](https://github.com/apache/airflow/pull/77188), and the image installs it
from a pinned commit of that pull request (`PROVIDER_SPEC` in the `Dockerfile`). Once it is
released, the image will install it from PyPI.

## Run it

You need:

- Docker with Compose v2.24.4 or later, and about 4 GB of memory for Docker;
- free ports 8080, 8181, 8182, 9000, 9001 and 4040.

```bash
git clone https://github.com/XD-DENG/airflow-polaris-provider-quickstart.git
cd airflow-polaris-provider-quickstart
./start.sh
```

The first run takes a few minutes: it builds the Airflow image, pulls the other images (Spark
alone is about 1.3 GB) and downloads the Iceberg jars (about 110 MB, cached afterwards).
When it finishes, open http://localhost:8080 and go to the [demo Dags](#demo-dags).

| Service | URL |
|---|---|
| Airflow UI | http://localhost:8080 (no login) |
| Polaris APIs | http://localhost:8181/api/catalog/v1, http://localhost:8181/api/management/v1 |
| RustFS console | http://localhost:9001 (`polaris_root` / `polaris_pass`) |
| Spark UI | http://localhost:4040 |

**Why `start.sh` and not `docker compose up`?** Polaris's setup creates `quickstart_user` with a
random secret that is printed once, in the `polaris-setup` log. `start.sh` starts Polaris, reads
that secret, then starts Spark and Airflow with it. A plain `docker compose up` starts everything,
but without the `polaris_quickstart_user` connection, and Spark cannot log in to Polaris.
Re-run `./start.sh` at any time, for example after changing the `Dockerfile`.

**Stop and remove:**

```bash
# Stop
docker compose -p polaris-quickstart -f docker-compose.yml -f docker-compose.airflow.yml stop
# Remove everything (add --rmi local to also delete the built Airflow image)
docker compose -p polaris-quickstart -f docker-compose.yml -f docker-compose.airflow.yml down -v
```

Polaris keeps its data in memory. After a restart you get a fresh catalog, a new `quickstart_user`
secret and an empty Airflow history; only the files in RustFS remain.

## Connections

The Airflow container creates these when it starts. See them under **Admin → Connections**, where
**Test** checks the two Polaris connections (Airflow's Spark Connect connection has no test).

| Connection | What it is for |
|---|---|
| `polaris_quickstart_root` | Polaris as the admin principal `root` |
| `polaris_quickstart_user` | Polaris as `quickstart_user`, a non-admin principal that manages the catalog's content |
| `spark_quickstart` | The Spark Connect server (`spark:15002`), whose Iceberg catalog points at Polaris |

## Demo Dags

Suggested order:

| # | Dag | What it shows |
|---|---|---|
| 1 | `polaris_quickstart_tables` | Namespaces and tables as `root`: create, update properties, rename, drop without purging, register again from the metadata file |
| 2 | `polaris_quickstart_access` | Read-only access for an `analyst` principal through Polaris's RBAC: principal → principal role → catalog role → privileges |
| 3 | `polaris_quickstart_user_can` | What `quickstart_user` can do: create a namespace, a table and a policy, attach the policy. Every task succeeds |
| 4 | `polaris_quickstart_user_cannot` | What it cannot do: create a catalog, principal or roles, grant privileges. Every task **fails on purpose** with HTTP 403, and is not retried |
| 5 | `polaris_quickstart_table_maintenance` | Policy-driven table maintenance, run on Spark (see below) |
| 6 | `polaris_quickstart_create_catalog` | Creates a catalog from a definition you pass when triggering it |

Trigger a Dag from the UI (**Dags**, then **Trigger**), or from the command line:

```bash
docker compose -p polaris-quickstart -f docker-compose.yml -f docker-compose.airflow.yml exec airflow airflow dags trigger <dag_id>
```

Every Dag can be re-run. Each Dag's page in the UI shows its full description.

### Table maintenance

`polaris_quickstart_table_maintenance` is the main demo. Polaris stores maintenance policies and
works out which ones apply to each table; Spark runs them. As `quickstart_user`, the Dag:

1. creates table `spark_demo.events` and writes three rows on Spark;
2. sets defaults on the namespace: data compaction, metadata compaction and snapshot expiry
   `keep-7-days`;
3. overrides snapshot expiry on the table with `keep-latest`. A policy attached to a table wins
   over one of the same type inherited from its namespace;
4. asks Polaris which policies apply to the table, turns each into an Iceberg procedure with the
   provider's `to_spark_sql` helper, and runs it on Spark.

The first run logs:

```
Before: 3 data files, 3 manifests, 3 snapshots
events: policy 'data-compaction' (inherited) -> CALL quickstart_catalog.system.rewrite_data_files(...)
events: policy 'metadata-compaction' (inherited) -> CALL quickstart_catalog.system.rewrite_manifests(...)
events: policy 'keep-latest' (attached to the table) -> CALL quickstart_catalog.system.expire_snapshots(...)
After: 1 data files, 1 manifests, 1 snapshots
```

Change a policy in Polaris and re-run: the maintenance follows, without changing the Dag.

### Create a catalog

`polaris_quickstart_create_catalog` needs a catalog definition, passed as the `catalog` parameter
when you trigger it. The Dag's documentation has a complete example. Use a bucket other than
`s3://bucket123`: `quickstart_catalog` owns all of it, and Polaris refuses overlapping locations.

## Security notes

This stack is open by design, for your own machine only:

- Every port is bound to `127.0.0.1`. Upstream's Polaris debug port (5005) is dropped.
- Airflow needs no login, and every user is an admin.
- The credentials are the quickstart's well-known defaults (`root` / `s3cr3t` for Polaris,
  `polaris_root` / `polaris_pass` for RustFS). All of them, including `quickstart_user`'s secret,
  are visible with `docker inspect` or in the `polaris-setup` log.

Do not expose this stack to a network or use it for real data.

## Check the Dags

`tests/test_dags.py` checks that every demo Dag imports. Build the image first (`./start.sh` does),
then, from the repository root:

```bash
docker run --rm --entrypoint bash -v "$PWD:/quickstart" -w /quickstart \
  airflow-polaris-quickstart:3.3.2 \
  -c 'pip install -q pytest && python -m pytest -p no:cacheprovider tests'
```

## Files

| File | What it is |
|---|---|
| `start.sh` | Starts everything (see [Run it](#run-it)) |
| `docker-compose.yml` | Verbatim copy of Apache Polaris's quickstart compose file (`site/content/guides/quickstart/`, commit `94e51a8632`). Do not edit; re-copy to update |
| `docker-compose.airflow.yml` | Overlay: adds Spark and Airflow, pins Polaris to 1.9.0, keeps ports local. Its comments explain the setup |
| `Dockerfile` | Airflow 3.3.2 with the Polaris provider (`PROVIDER_SPEC`) and Airflow's Spark provider |
| `dags/` | The demo Dags, mounted into Airflow (changes are picked up live) |
| `tests/` | The Dag import check |

## Learn more

- The provider's pull request, [apache/airflow#77188](https://github.com/apache/airflow/pull/77188),
  with its how-to guide in `providers/apache/polaris/docs/`
- [Apache Polaris documentation](https://polaris.apache.org/)
- [Apache Airflow documentation](https://airflow.apache.org/docs/)

## License

Apache License 2.0; see [LICENSE](LICENSE). `docker-compose.yml` is a verbatim copy of a file from
Apache Polaris; see [NOTICE](NOTICE).
