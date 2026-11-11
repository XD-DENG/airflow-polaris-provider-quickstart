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

# Quickstart: Polaris + Airflow with this provider

Runs the [Apache Polaris quickstart](https://polaris.apache.org/) (Polaris + RustFS for S3
storage, with a catalog, principal and roles created for you) plus an Airflow 3.3.2 instance that
has this provider installed and two ready-to-use connections: `polaris_quickstart_root` (the `root`
principal) and `polaris_quickstart_user` (the quickstart's `quickstart_user` principal).

| File | What it is |
|---|---|
| `docker-compose.yml` | **Verbatim copy** of upstream's `site/content/guides/quickstart/docker-compose.yml` (apache/polaris `main`, last changed in `a324e7776`). Do not edit; re-copy to update. |
| `docker-compose.airflow.yml` | Overlay: adds the `airflow` service, and makes upstream's `bucket-setup` step tolerate an existing bucket so `up` can be re-run. |
| `start.sh` | Starts everything: Polaris first, then reads `quickstart_user`'s credentials from the setup log and starts Airflow with them. |
| `Dockerfile` | `apache/airflow:3.3.2` + this provider (built from the repository) + `apache-polaris` 1.8.0 + `pyiceberg` (for `get_iceberg_catalog()`; the demo Dags don't need it), installed against Airflow's 3.3.2 constraints. |
| `dags/` | Demo Dags, mounted into Airflow. |
| `docker-compose.spark.yml`, `spark/dags/` | The optional [Spark add-on](#optional-spark-add-on): a Spark Connect server and a Dag that runs the table maintenance on it. |
| `tests/` | Checks that the demo Dags import (run with the provider's unit tests). |

## Run

Needs Docker with Compose v2.20 or later, and free ports 8080, 8181, 8182, 5005 (Polaris's debug
port, from upstream's file), 9000 and 9001 (and 4040 with the Spark add-on). The first run builds the Airflow image and pulls the
Polaris, RustFS and helper images. Upstream's file uses `apache/polaris:latest`; the overlay
pins it to 1.8.0, the version this provider is tested with.

From this directory:

```bash
./start.sh
```

It runs `docker compose -p polaris-quickstart -f docker-compose.yml -f docker-compose.airflow.yml`
twice: first `up` for the Polaris services, then, once it has read `quickstart_user`'s
credentials from the setup log, `up --build` for Airflow. Run it again at any time, for example
after changing the provider's code.

The project name `polaris-quickstart` matches upstream's command, so if you already started the
upstream quickstart, this adds Airflow to the running stack instead of starting a second one.

A plain `docker compose ... up` also works, but without the `polaris_quickstart_user` connection.

| Service | URL |
|---|---|
| Airflow UI | http://localhost:8080 (no login: local quickstart, every user is an admin) |
| Polaris APIs | http://localhost:8181/api/catalog/v1, http://localhost:8181/api/management/v1 |
| RustFS console | http://localhost:9001 (`polaris_root` / `polaris_pass`) |

Stop: `docker compose -p polaris-quickstart -f docker-compose.yml -f docker-compose.airflow.yml stop`
(add `-f docker-compose.spark.yml` if you started the Spark add-on).
Polaris keeps its data in memory and Airflow's database lives in its container, so after the next
`./start.sh` you get a fresh catalog, a new `quickstart_user` secret and an empty Airflow history;
only the files in RustFS survive. Remove everything: same command with `down -v` (add
`--rmi local` to also delete the built `airflow-polaris-quickstart` image).

## What is pre-configured

**The `polaris_quickstart_root` connection.** An Airflow Connection stores how to reach and log in to an
external system; tasks refer to it by its ID. This one holds the quickstart's `root` principal
(client ID and secret), realm `POLARIS`, `default_catalog=quickstart_catalog`, and reaches Polaris
at `http://polaris:8181` on the compose network. Every Polaris task in the `polaris_quickstart_access`,
`polaris_quickstart_table_maintenance`, `polaris_quickstart_tables` and `create_catalog_on_request`
Dags names it explicitly with `polaris_conn_id=ROOT_CONN_ID`.

It is stored in Airflow's database and listed under **Admin → Connections** in the UI, where you
can view, edit and test it (**Test** should report "Authenticated and read the config of catalog
'quickstart_catalog'."). The Airflow container creates it on startup with
`airflow connections add` (see `command` in `docker-compose.airflow.yml`), only if it does not
exist yet, so UI edits survive a restart. Airflow's database lives inside the container:
recreating the container resets it, and the connection is created again.

The variables upstream's file uses (`ROOT_CLIENT_ID`, `ROOT_CLIENT_SECRET`, `POLARIS_REALM`,
`CATALOG_NAME`) also flow into the Airflow connection, so overriding them keeps both in sync.

**The `polaris_quickstart_user` connection.** Same settings, but it logs in as
`quickstart_user`, the non-admin principal upstream's setup creates. Upstream gives it a random
secret that is printed once, in the `polaris-setup` service's log, and that Polaris never returns
again. `start.sh` reads the client ID and secret from that log and passes them to the Airflow
service, which creates the connection the same way as `polaris_quickstart_root`. The quickstart's
Polaris keeps its data in memory, so recreating the Polaris container creates a new
`quickstart_user` secret; `start.sh` picks it up the next time it runs.

## Demo Dags

All are manual (`schedule=None`). Trigger them from the UI (**Dags**, then ▶ **Trigger**), or with
`docker compose -p polaris-quickstart -f docker-compose.yml -f docker-compose.airflow.yml exec airflow airflow dags trigger <dag_id>`.
All can be re-run: each run ends in the same state (`polaris_quickstart_user_cannot` always fails,
by design).

**`polaris_quickstart_access`**: gives an `analyst` principal read-only access to the catalog
through Polaris's two-level RBAC: principal `analyst` → principal role `analyst_role` → catalog
role `reader` → `NAMESPACE_READ_PROPERTIES` and `TABLE_READ_DATA` (which in Polaris also allow
listing namespaces and tables and reading table properties). The last task logs the grants. (`analyst` is meant for an external identity provider; the
provider never returns client secrets.)

**`polaris_quickstart_table_maintenance`**: policy-driven table maintenance.

1. Creates namespace `sales` with tables `customers` and `orders`.
2. Declares snapshot expiry in Polaris: `keep-7-days` on the namespace, overridden by
   `keep-30-days` on `sales.orders`.
3. Asks Polaris which policy applies to each table, then runs one mapped task per table that logs
   the Iceberg procedure a Spark job would run, built with the provider's `to_spark_sql` helper,
   for example:

   ```
   customers: policy 'keep-7-days' (inherited) -> CALL quickstart_catalog.system.expire_snapshots(table => 'quickstart_catalog.sales.customers', older_than => TIMESTAMP '...', retain_last => 10)
   orders: policy 'keep-30-days' (attached to the table) -> CALL quickstart_catalog.system.expire_snapshots(table => 'quickstart_catalog.sales.orders', older_than => TIMESTAMP '...')
   ```

   Change a policy in Polaris and re-run: the plan follows. Nothing is executed here; the
   [Spark add-on](#optional-spark-add-on) runs the same kind of SQL for real.

**`polaris_quickstart_tables`**: manages namespaces and tables in `quickstart_catalog` with the
provider's operators, as `root`:

1. creates namespaces `inventory` and `inventory_archive`, and updates the properties of
   `inventory` (sets `retention`, removes `draft`);
2. creates table `inventory.stock`, partitioned by day and sorted by SKU (schema, partition spec
   and sort order in the Iceberg REST JSON shapes);
3. renames it to `inventory_archive.stock_2026`;
4. drops it *without* purging, so its data and metadata files stay in storage (see them in the
   RustFS console under `bucket123/inventory/stock/`);
5. registers it again, as `inventory.stock`, from the metadata file `create_table` returned;
6. sets snapshot-retention table properties on it;
7. drops the now empty `inventory_archive` namespace and logs the final state.

Every run ends in the same state, so it can be re-run. The table operators never request storage
credentials, and their results (in XCom) contain only the table's name, UUID, locations and format
version.

**`polaris_quickstart_user_can`** and **`polaris_quickstart_user_cannot`**: the same Polaris
seen through a non-admin principal, `quickstart_user`, which upstream's setup gives
`CATALOG_MANAGE_CONTENT` on `quickstart_catalog` (principal `quickstart_user` → principal role
`quickstart_user_role` → catalog role `quickstart_catalog_role`). Every task uses the
`polaris_quickstart_user` connection.

- **`polaris_quickstart_user_can`** (every task succeeds): creates namespace `marketing` and table
  `marketing.campaigns`, creates the `keep-14-days` snapshot-expiry policy, attaches it to the
  namespace, and resolves the policies in effect per table. Managing the catalog's *content* is
  exactly what `CATALOG_MANAGE_CONTENT` allows.
- **`polaris_quickstart_user_cannot`** (every task **fails, as intended**): tries to create a
  catalog, a principal, a principal role and a catalog role, and to grant its own catalog role
  `CATALOG_MANAGE_ACCESS`. The first three need the `service_admin` role; the last two need
  `CATALOG_MANAGE_ACCESS`. Polaris refuses each with HTTP 403, and the task log shows Polaris's
  message naming the principal, its roles and the refused operation. The Dag sets `retries=2`,
  but each task fails at once: retrying cannot fix a missing privilege, so the operators skip
  retries for it.

**`create_catalog_on_request`**: creates a catalog from a definition you pass when triggering
the Dag: in the UI (Trigger, then fill in the `catalog` parameter), with the REST API, or with
`airflow dags trigger create_catalog_on_request --conf '{"catalog": {...}}'`. The Dag's
documentation has a complete example. Polaris refuses a catalog whose locations overlap another
catalog's, and `quickstart_catalog` owns all of `s3://bucket123`, so use another bucket.
Re-running with an existing name succeeds without changing that catalog.

## Optional: Spark add-on

The `polaris_quickstart_table_maintenance` Dag only prints the maintenance SQL. The Spark add-on
runs it. Start the quickstart with:

```bash
./start.sh --with-spark
```

This adds `docker-compose.spark.yml` to the stack:

- a `spark` service: a Spark Connect server (Spark 4.1.3 with Iceberg 1.11) whose catalog
  `quickstart_catalog` points at Polaris and authenticates as `quickstart_user`. Spark's UI is at
  http://localhost:4040;
- Airflow's Spark provider in the Airflow image (the pure-Python Spark Connect client, no Java),
  and a `spark_quickstart` connection (`spark_connect`, `spark:15002`);
- the **`polaris_quickstart_spark_maintenance`** Dag, which creates table `spark_demo.events`,
  writes three rows on Spark (three data files, manifests and snapshots), declares
  data-compaction, metadata-compaction and snapshot-expiry policies on the namespace, resolves
  them, turns each into an Iceberg procedure call with `to_spark_sql` and runs it on Spark. The
  first run logs:

  ```
  Before: 3 data files, 3 manifests, 3 snapshots
  ...
  After: 1 data files, 1 manifests, 1 snapshots
  ```

  Later runs start from 4 (the previous run's file plus three new ones) and end the same way.

It needs about 2 GB more memory, and the first start downloads the Spark image (about 1 GB) and
the Iceberg jars (cached in the `spark-ivy` volume). Without `--with-spark`, none of this is
started or installed.

Three details of the setup, all specific to this local stack:

- Spark shares RustFS's network (`network_mode: service:rustfs`), because Polaris gives clients
  the catalog's storage endpoint `http://localhost:9000`, which there is RustFS. Spark therefore
  has no address of its own: other services reach Spark Connect at `spark:15002`, a network alias
  of the `rustfs` service.
- `quickstart_user`'s credential and the storage keys are kept off Spark's command line, which
  Spark prints when it starts: the service gets the credential as environment variables and writes
  both to a Spark properties file, and Spark's UI shows them redacted. The credential is still
  visible to `docker inspect` and `docker compose config`, like any container environment, and in
  the `polaris-setup` log, where upstream's setup prints it.
- Spark uses RustFS's quickstart keys for storage instead of credentials vended by Polaris. RustFS
  refuses the batch deletes Iceberg uses (`DeleteObjects`) under the table-scoped credentials
  Polaris vends, so snapshot expiry would leave every file in place.

## Notes

- **Polaris SDK 1.8.0:** the provider requires `apache-polaris>=1.9.0`, which is not released yet,
  so the image installs 1.8.0 and the provider with `--no-deps`. 1.8.0's pydantic and boto3 ranges
  match Airflow 3.3.2's pins, so nothing in the image changes version. Switch to a normal install
  once 1.9.0 is on PyPI.
- **`common-compat`:** the provider needs `apache-airflow-providers-common-compat>=1.22.0`;
  Airflow 3.3.2's constraints pin 1.19.0, so the Dockerfile lifts that one pin.
- **Code changes** to the provider need a rebuild: re-run `./start.sh`, which rebuilds the image
  and passes `quickstart_user`'s credentials (a bare `up --build airflow` drops the
  `polaris_quickstart_user` connection). Dag changes are picked up live from `dags/`.
- **Writing table data** from Airflow directly (pyiceberg in a task) is not set up: the catalog's
  storage endpoint for clients is `http://localhost:9000`, which inside the Airflow container is
  not RustFS. Creating tables works because Polaris writes table metadata itself, and the
  [Spark add-on](#optional-spark-add-on) writes data through Spark.
