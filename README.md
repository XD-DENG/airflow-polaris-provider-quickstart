# Unofficial quickstart: the Apache Airflow provider for Apache Polaris

> [!IMPORTANT]
> This is an **unofficial, personal demo** for learning and trying things out. It is not a project
> or release of the Apache Software Foundation, Apache Airflow or Apache Polaris, it is not endorsed
> by them, and it is not meant for production use. The provider itself is an official Apache
> Airflow release; see its
> [documentation](https://airflow.apache.org/docs/apache-airflow-providers-apache-polaris/stable/index.html).

A local playground for `apache-airflow-providers-apache-polaris`, the Apache Airflow provider for
[Apache Polaris](https://polaris.apache.org/), an open-source Apache Iceberg REST catalog.
One command starts:

- the [Apache Polaris quickstart](https://polaris.apache.org/guides/quickstart/): Polaris and
  RustFS (S3 storage), with a catalog, a principal and roles created for you;
- an Apache Spark Connect server with Iceberg;
- Airflow 3.4.1 with the provider installed, three connections and six demo Dags.

The image installs the provider's 0.1.0 release from
[PyPI](https://pypi.org/project/apache-airflow-providers-apache-polaris/) (`PROVIDER_SPEC` in the
`Dockerfile`).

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
If you ran an earlier version of this quickstart, the browser may still have the old Airflow UI
cached and show "Importing a module script failed": do a hard reload (⇧⌘R, or ⌥⌘R in Safari).

| Service | URL |
|---|---|
| Airflow UI | http://localhost:8080 (no login) |
| Polaris APIs (base URLs for API clients, not web pages) | http://localhost:8181/api/catalog/v1, http://localhost:8181/api/management/v1 |
| RustFS console | http://localhost:9001 (`polaris_root` / `polaris_pass`) |
| Spark UI | http://localhost:4040 |

**Why `start.sh` and not `docker compose up`?** Polaris's setup creates `quickstart_user` with a
random secret that is printed once, in the `polaris-setup` log. `start.sh` starts Polaris, reads
that secret, then starts Spark and Airflow with it. Do not run a plain `docker compose up`: it
reads only `docker-compose.yml`, upstream's file, which publishes Polaris's ports, including its
Java debug port 5005, on every network interface. With both files but without `start.sh`, the
`polaris_quickstart_user` connection is missing and Spark cannot log in to Polaris.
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

`polaris_quickstart_create_catalog` also needs a catalog definition; see
[Create a catalog](#create-a-catalog). Every Dag can be re-run. Each Dag's page in the UI shows its
full description.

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

Each run writes three more rows, so later runs start from 4 data files, manifests and snapshots
(the compacted one from the previous run plus three new ones) and end at 1 again.
Change a policy in Polaris and re-run: the maintenance follows, without changing the Dag.

### Create a catalog

`polaris_quickstart_create_catalog` needs a catalog definition in Polaris's JSON shape, passed as
the `catalog` parameter when you trigger it. In the UI, fill it in when you trigger the Dag; from
the command line:

```bash
docker compose -p polaris-quickstart -f docker-compose.yml -f docker-compose.airflow.yml exec airflow \
  airflow dags trigger polaris_quickstart_create_catalog --conf '{"catalog": {
  "type": "INTERNAL", "name": "team_catalog",
  "properties": {"default-base-location": "s3://team-bucket/team_catalog"},
  "storageConfigInfo": {"storageType": "S3", "allowedLocations": ["s3://team-bucket/team_catalog"],
    "endpoint": "http://localhost:9000", "endpointInternal": "http://rustfs:9000",
    "pathStyleAccess": true, "region": "us-west-2"}}}'
```

Use a bucket other than `s3://bucket123`: `quickstart_catalog` owns all of it, and Polaris refuses
overlapping locations.

## Security notes

This stack is open by design, for your own machine only:

- Every port is bound to `127.0.0.1`. Upstream's Polaris debug port (5005) is dropped. This holds
  only when both compose files are used, as `start.sh` does.
- Airflow needs no login, and every user is an admin.
- The credentials are the quickstart's well-known defaults (`root` / `s3cr3t` for Polaris,
  `polaris_root` / `polaris_pass` for RustFS). All of them, including `quickstart_user`'s secret,
  are visible with `docker inspect` or in the `polaris-setup` log.

Do not expose this stack to a network or use it for real data.

## Check the Dags

`tests/test_dags.py` checks that every demo Dag imports. Build the image first (`./start.sh` does),
then, from the repository root:

```bash
docker run --rm --entrypoint bash -v "$PWD:/quickstart" -w /quickstart -e PYTHONDONTWRITEBYTECODE=1 \
  airflow-polaris-quickstart:3.4.1 \
  -c 'pip install -q pytest && python -m pytest -p no:cacheprovider tests'
```

## Files

| File | What it is |
|---|---|
| `start.sh` | Starts everything (see [Run it](#run-it)) |
| `docker-compose.yml` | Verbatim copy of [Apache Polaris's quickstart compose file](https://github.com/apache/polaris/blob/94e51a863245474f401a5b24b423e3b8b080a9c5/site/content/guides/quickstart/docker-compose.yml) (commit `94e51a8632`). Do not edit; re-copy to update |
| `docker-compose.airflow.yml` | Overlay: adds Spark and Airflow, pins Polaris to 1.10.0, keeps ports local. Its comments explain the setup |
| `Dockerfile` | Airflow 3.4.1 with the Polaris provider (`PROVIDER_SPEC`) and Airflow's Spark provider |
| `dags/` | The demo Dags, mounted into Airflow (changes are picked up live) |
| `tests/` | The Dag import check |

## Learn more

- [The provider's documentation](https://airflow.apache.org/docs/apache-airflow-providers-apache-polaris/stable/index.html):
  connections, operators and security
- [Apache Polaris documentation](https://polaris.apache.org/)
- [Apache Airflow documentation](https://airflow.apache.org/docs/)

## Reporting issues

- This quickstart (`start.sh`, the compose files, the demo Dags): open an issue in this repository.
- The provider itself (`apache-airflow-providers-apache-polaris`): open an issue in
  [apache/airflow](https://github.com/apache/airflow/issues); the provider is part of Apache
  Airflow.
- Apache Polaris: [apache/polaris](https://github.com/apache/polaris/issues).
- Security vulnerabilities: do not open a public issue. For the provider or Airflow, follow
  [Apache Airflow's security policy](https://github.com/apache/airflow/security/policy); for
  Polaris, the [ASF security process](https://www.apache.org/security/).

## License

Apache License 2.0; see [LICENSE](LICENSE). `docker-compose.yml` is a verbatim copy of a file from
Apache Polaris; see [NOTICE](NOTICE).

Apache®, Apache Airflow, Airflow, Apache Polaris, Polaris, Apache Iceberg, Iceberg, Apache Spark and
Spark are either registered trademarks or trademarks of the Apache Software Foundation in the United
States and/or other countries. No endorsement by the Apache Software Foundation is implied by the use
of these marks.
