# Fresh Superset re-import after the layout fix: protocol, version 2

Written and committed alone on 24 December 2026, after the first scored re-import under
[`SUPERSET_REIMPORT_PROTOCOL.md`](SUPERSET_REIMPORT_PROTOCOL.md) **failed** and after the builder fix
`131cc84`, before any run of this version. Version 1 and its evidence
(`bench/superset_reimport_2026-12-24.json`) stay as they are; that failure is not rescored.

## What version 1 found

F1 (import) and F2 (filters) held. F3 and F4 failed: each re-imported dashboard drew every chart twice
(8 holders for 4 charts, 6 for 3), although every chart query returned the 23 October counts. The
exported layout listed each chart twice. The builder's own layout entries carried `chartId` but no chart
UUID, and Superset 4.1.2's exporter appends a second, UUID-bearing entry for every chart that the layout
does not reference by UUID. The original instance showed each chart once; anything imported from the
ZIP showed it twice. `131cc84` puts each chart's UUID in its layout entry and makes the builder refuse
an export that lists a chart twice or without a UUID.

## Question

With the fix, does a new export from the original instance recreate both dashboards in a fresh Superset
with each chart once, every chart returning the 23 October counts and drawing in a real browser?

## Set-up (fixed before the run)

- **Data services**, as in version 1: MinIO, metastore PostgreSQL, Trino 483 and ClickHouse 25.8 on the
  kept 22 October volumes; nothing else from the pipeline runs.
- **Phase A, new export.** Start the original Compose `superset` service on its kept
  `gamestream-full_superset_data` volume (port 18088). Run the fixed builder once:
  `scripts/superset_dashboards.py --compare-range '2026-02-01T00:00:00 : 2026-02-02T00:00:00'
  --out superset/exports/gamestream_dashboards_2026-12-24.zip`. This updates the two existing dashboards
  in place, as the builder always does. Stop the original `superset` service afterwards.
- **Phase B, fresh import.** Exactly version 1's set-up with the new ZIP: container
  `gs-reimport-superset`, a new empty volume, port 18089, one `POST /api/v1/dashboard/import/` with
  `overwrite=false` and the ClickHouse demo password, and the unchanged browser script.
- **Expected values** are still the 23 October ones in `bench/dashboard_filters_2026-10-23.json`,
  matched by chart name. No data changed since then.

## Criteria (all must hold)

- **E1 — export.** The builder exits 0. Each dashboard's exported layout has exactly one entry per chart
  (3 and 4), each with a UUID, and no appended row. The builder's reported row counts at the default
  range and for 1 February equal the 23 October ones for all 7 charts.
- **F1–F4** exactly as defined in version 1, applied to the new ZIP and the fresh instance.

## Outcomes

- **Pass** if E1 and F1–F4 all hold; **fail** if any evaluated criterion does not hold.
- **Invalid** only if set-up breaks before the builder writes the export (phase A) or before the import
  request is sent (phase B), on the same terms as version 1. Once the builder has written the export,
  the attempt is scored.
- The first scored attempt is the result.

## Limits stated in advance

As version 1: same host, same Superset version, the same three synthetic days, and the filtered view
opened through the URL. In addition, the new export comes from the same instance that built it, so
this does not show that the 22 or 23 October ZIPs import cleanly; they do not, and stay as historical
files. `chartsInScope` in the exported filter still holds the original instance's chart IDs because
Superset 4.1.2's importer does not remap it; F2 checks it against the charts actually on each imported
dashboard, so a mismatch would fail F2.

## Clean-up

As version 1. Also stop the original `superset` service. Keep every 22 October volume.
