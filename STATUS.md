# Implementation status

Tracks where the provider stands against the proposal and design docs. These live in
`~/Desktop/airflow-polaris-provider/`: the Proposal, the TODO and the Connection Design.
Standalone-only file; not copied into the Airflow tree.

Last updated: 2026-10-22.

## Done (Phase 1)

| Area | What | Commit |
|---|---|---|
| Scaffold | Layout matching `providers/apache/polaris/`, `provider.yaml` (incubation, `polaris` connection with `conn-fields`), `pyproject.toml` from the provider template, README, docs boilerplate, standalone tooling | `8ca3bfc` |
| Hooks | `PolarisHook` (auth types `internal`/`oidc`/`token`, token cache + refresh + one retry on 401, realm header, TLS, translated errors, `test_connection`, `get_iceberg_rest_properties()` for Spark/Trino); `PolarisManagementHook` (catalogs, principals, roles, assignments, grants); `PolarisCatalogHook` (namespaces/tables, policies, notifications, pyiceberg catalog) | `9e3dfff` |
| Operators | 20 idempotent operators for catalogs, principals, RBAC and policies, incl. `PolarisGetApplicablePoliciesOperator(per_table=True)` | `a440ff3` |
| Tests | Unit tests run the real SDK against an in-process fake Polaris; DAG serialization of every operator; integration tests + docker-compose for a real Polaris; two example DAGs written as system tests | `a440ff3`, `d116db0` |
| Quickstart | `quickstart/`: upstream Polaris quickstart (verbatim) + overlay adding Airflow 3.3.2 with this provider, `polaris_quickstart_root` and `polaris_quickstart_user` connections (named explicitly in the DAGs; `start.sh` reads `quickstart_user`'s credentials from the setup log) and demo Dags (RBAC provisioning; policy-driven maintenance plan; what `quickstart_user` can and cannot do; namespace and table lifecycle; a catalog created on request) | `1918c26`; compat fix `fb353fc` |
| Fail fast | Operators fail without retries on errors a retry cannot fix (connection config, rejected credentials, 403, 400, 404); transient errors keep Airflow's retries. `PolarisError.retryable` exposes the classification to hook users | `ccc0662` |
| Namespaces and tables | 8 operators (`operators/namespace.py`, `operators/table.py`): create / update properties / drop namespaces; create / drop (`purge=False` by default) / update properties / register / rename tables. Definitions in Iceberg REST JSON; no storage credentials requested or returned. Scope decided with Polaris PMC members: the provider manages everything a Polaris catalog defines; table data stays with pyiceberg and engines | see git log |
| Docs | `connections.rst` (auth, fields, troubleshooting), `operators/polaris.rst` (how-to with included snippets), `index.rst` | `8b2733d` |

Checks at last update: 249 unit tests, 13 integration tests and 3 system tests pass, 96% coverage; ruff (Airflow's root config), mypy and
the `provider.yaml` schema / `get_provider_info.py` check are clean.

## Differences from the proposal

| Proposal | Implementation | Why |
|---|---|---|
| Generic-table operators | Not included | Decided: generic tables are beta in Polaris |
| `PolarisRotatePrincipalCredentialsOperator` | Not included | Decided: no secret hand-off, so a rotate would leave a new secret nobody can read and lock clients out |
| `PolarisCreatePrincipalOperator` | Returns no credentials; secret masked and discarded | Same decision; docs say how to get credentials out of band |
| `PolarisAssignRoleOperator` | Split into `PolarisAssignPrincipalRoleOperator` and `PolarisAssignCatalogRoleOperator` | The two RBAC levels take different arguments |
| (not listed) | Added `Delete…`/`Revoke…` operators and `PolarisDropPolicyOperator` | Teardown for provisioning (use case U2) |

The Proposal (§5) and TODO were synced with these differences on 2026-10-22.

## Findings during implementation

- pyiceberg's newer `auth: oauth2` block requests tokens without the catalog session's headers,
  so the realm header would not reach Polaris's token endpoint (wrong realm for non-default
  realms). `internal` connections therefore use pyiceberg's legacy `credential` flow.
  Connection Design §4.5 is corrected.
- Fixed before committing: the connection config's `repr` printed the client secret; Airflow's
  lint forbids `assert` in source; the example DAG's teardown ran in parallel with the mapped
  maintenance tasks.

## Verified end to end (2026-10-22)

In the quickstart stack (Polaris `apache/polaris:latest` + RustFS, Airflow 3.3.2 image): Test Connection
passes; both demo DAGs succeed via `airflow dags test` and via the scheduler, including re-runs
(idempotent). This exercised internal auth with realm header, catalog/role/grant/principal operators,
policy create/attach/override, `PolarisGetApplicablePoliciesOperator(per_table=True)` with dynamic
mapping, and `get_iceberg_catalog()` creating namespaces and tables through pyiceberg.

Found and fixed: `common-compat` minimum raised from 1.12.0 to 1.22.0 (`mask_secret` is only exported
from 1.22.0; the hook failed to import on Airflow 3.3.2's pinned 1.19.0).

Integration tests (`tests/integration`, 8 tests) pass against `apache/polaris:latest` and leave no
catalogs behind. Two test bugs fixed on the first run: the catalog payload lacked the
`default-base-location` the SDK model requires, and the fixture catalog now grants
`CATALOG_MANAGE_CONTENT` to `catalog_admin` (root cannot create tables otherwise). Their compose
file uses port 8181, like the quickstart; stop one before starting the other.

## Review fixes (2026-10-22)

A four-way review (correctness, conventions, simplification, tests) led to a simplification
commit and these bug fixes, each verified against a real Polaris:

- Revoke operators skip an absent assignment or grant (Polaris answers 400 `GRANT_NOT_FOUND`, not 404).
- Attaching a policy no longer hides a 409: a second policy of the same type on a target fails.
- Policy updates keep the description or content that is not passed (Polaris clears omitted fields).
- 409 "already exists" is not retryable; network errors are translated and retryable.
- Spark/Trino properties carry the scope, so Spark's token exchange refresh works.
- pyiceberg OIDC with custom TLS uses the session-based flow; invalid arguments fail without retry.

Test restructuring (done): `tests/` now matches the Airflow tree: Airflow's `tests/conftest.py`,
one test file per module (`test_project_structure.py`), helpers from `tests_common` (a
standalone shim in `dev/shims`), integration tests split by module and gated by
`INTEGRATION_POLARIS` like Breeze integrations, a Breeze integration file pinned to
`apache/polaris:1.8.0`, and self-contained system tests (the policies example now creates and
removes its own catalog and table; both examples use `ALL_DONE` teardowns, since Airflow rejects
`as_teardown` setups followed by the `watcher`). Convention fixes in `src/` and docs are still open.

## Upstream findings (namespaces and tables, 2026-10-23)

Worth reporting to Polaris:

- **SDK drops `spec-id` and `order-id`** when serializing `CreateTableRequest` (the Iceberg OpenAPI
  spec marks them read-only), but Polaris's parser requires them: partitioned or sorted tables
  fail with a bare HTTP 400. The hook sends these two fields verbatim and fills in 0 / 1.
- **SDK cannot deserialize `TableUpdate` / `TableRequirement` from dicts** (subtype fields are
  lost); the hook builds the concrete models instead.
- **Polaris (1.8) answers 409 "Concurrent modification"** to a namespace properties request that
  both sets and removes keys, after applying only the updates. The hook sends two requests.
- **SDK cannot parse (or send) tables with Iceberg v3 field defaults** (`initial-default`,
  `write-default`): its `PrimitiveTypeValue` model rejects them, although Polaris accepts them.
  The hook therefore sends create-table bodies verbatim and reads table responses as Iceberg REST
  JSON (`*_without_preload_content`), so table methods return dicts, not SDK models.

Details and draft issues: `Airflow-Polaris-Upstream-Bugs.md` (outside the repo).

## Not verified yet

- [x] **Example Dags** run as system tests against a real Polaris (standalone, via `dev/shims`).
- [ ] **Docs** were checked with docutils, not a full Sphinx build in the Airflow tree.
- [ ] **SDK version:** the provider requires `apache-polaris>=1.9.0` (not released yet). Locally,
  `dev/overrides.txt` installs 1.8.0 as a stand-in for the upstream dependency fix.

## Open items

- [ ] Integration logo for `provider.yaml`, sourced from the Polaris project.
- [x] Sync the Proposal and TODO with the differences above (2026-10-22).
- [ ] Phase 2: maintenance helpers (`to_spark_sql`, `to_trino_sql`, Proposal §5.4.1) and the access-as-code operator.
