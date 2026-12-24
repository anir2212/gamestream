# Fresh Superset re-import of the 23 October dashboard export: protocol

Written and committed alone on 24 December 2026, before the checker exists and before any Superset,
Trino or ClickHouse container has started this month.

## Question

`superset/exports/gamestream_dashboards_2026-10-23.zip` was exported from the Superset instance that
built the dashboards. RESULTS says it "was not re-imported into a fresh Superset". Does that ZIP, on
its own, recreate both dashboards in a Superset that has never seen them, so that every chart queries
the kept 22 October data, returns the counts recorded on 23 October, and draws in a real browser?

## Set-up (fixed before the run)

- **Data services.** Only MinIO, the metastore PostgreSQL (Iceberg JDBC catalog), Trino 483 and
  ClickHouse 25.8, started with `docker compose -p gamestream-full -f compose/compose.yaml --profile
  lakehouse up -d minio metastore-db trino clickhouse` on the named volumes kept from 22 October, as on
  23 October. Kafka, Spark, Airflow, dbt and the original Superset do not run. Nothing writes to those
  services; the check only reads.
- **Fresh Superset.** The image built from `compose/superset/Dockerfile` (Superset 4.1.2 plus the two
  pinned drivers), run as a separate container `gs-reimport-superset` on the `gamestream-full_game`
  network, with a **new, empty** named volume `gs_reimport_superset_home` and loopback port 18089. It
  uses the Compose service's own start command (`db upgrade`, `fab create-admin`, `init`, `run`). The
  original `gamestream-full_superset_data` volume is never mounted. Before the import the fresh
  instance must hold 0 dashboards, 0 charts, 0 datasets and 0 databases; otherwise the attempt is
  invalid.
- **Import.** One `POST /api/v1/dashboard/import/` with the unchanged ZIP, `overwrite=false`, and the
  masked ClickHouse password supplied through the endpoint's `passwords` field as
  `{"databases/GameStream_ClickHouse.yaml": "local-demo-only"}` (the local demo value already in
  `compose/compose.yaml`). No object is edited after the import.
- **Browser.** `scripts/superset_browser_check.mjs`, unchanged in behaviour, with `SUPERSET_BASE`
  pointed at the fresh instance. The checker commit may add an optional `FILTER_ID` environment
  override, because the filter's ID comes from the ZIP while the dashboard's new numeric ID is
  assigned by the fresh instance.
- **Expected values** are the 23 October ones in `bench/dashboard_filters_2026-10-23.json`, matched by
  chart name, not by numeric ID.

## Criteria (all must hold)

- **F1 — import.** The import returns HTTP 200 on its one attempt. Afterwards the fresh instance holds
  exactly 2 dashboards, 7 charts, 7 datasets and 2 databases, with the 2 dashboard titles and 7 chart
  names in the ZIP.
- **F2 — filter carried over.** Each imported dashboard's metadata has one native time-range filter
  whose ID is the one in the ZIP (`NATIVE_FILTER-gamestream-date-1` or `-2`), with default value
  `2026-01-01T00:00:00 : 2026-02-04T00:00:00`, scoped to all of that dashboard's charts.
- **F3 — default view.** For each dashboard, opened with no URL filter: every chart holder draws
  (3/3 and 4/4), there are 0 error alerts, every chart-data request carries the default range, reports
  `success`, and returns the 23 October row count for that chart (48,939 for each minute chart, 3 for
  the funnel, 2 for retention, 20 for the leaderboard, 34 for DAU/WAU/MAU).
- **F4 — filtered view.** For each dashboard, opened with the 1 February range
  `2026-02-01T00:00:00 : 2026-02-02T00:00:00` in the URL for its imported filter ID: all charts draw,
  0 error alerts, every request carries that range, reports `success` and returns the 23 October
  1 February count (1,425 for each minute chart, 1 for the funnel, 1 for retention, 20 for the
  leaderboard, 1 for DAU/WAU/MAU).

## Outcomes

- **Pass** if F1–F4 all hold. **Fail** if any criterion is evaluated and does not hold; a failed
  criterion stays failed and is reported as such.
- **Invalid** only if set-up breaks before the import request is sent (an image that will not pull or
  build, a data service that will not become ready within 5 minutes, or a fresh instance that is not
  empty). Invalid attempts are kept as evidence, the cause is fixed without touching these criteria,
  and the next valid attempt is the result. Once the import request is sent, the attempt is scored.
- The first scored attempt is the result. There is no re-run to improve it.

## Limits stated in advance

Same host, same Superset version (4.1.2) and the same three synthetic days, so this shows that the
export is self-contained, not that it survives a Superset upgrade or that the dashboards say anything
about players. The filtered view is still opened through the URL, not by clicking the date picker.
Passwords are local demo values. No Kafka, Spark, Airflow or dbt path is exercised.

## Clean-up

Remove the `gs-reimport-superset` container and the `gs_reimport_superset_home` volume. Stop the four
data services with `docker compose ... stop` (no `down -v`), keeping every 22 October volume. Remove
the images pulled or built for the run. Record free disk before and after.
