"""Re-import the 23 October dashboard export into a fresh Superset and score it.

Follows docs/SUPERSET_REIMPORT_PROTOCOL.md (frozen before this file existed). With
``--build-export`` it follows version 2 (docs/SUPERSET_REIMPORT_PROTOCOL_V2.md): it first runs the
fixed builder against the original Superset to write a new export (phase A), then imports that.

    uv run python scripts/superset_reimport_check.py --label first \
        --out bench/superset_reimport_2026-12-24.json

Starts only MinIO, the metastore PostgreSQL, Trino and ClickHouse on the kept 22 October volumes,
builds the pinned Superset image, runs it as a separate container on a new empty volume, imports the
unchanged ZIP once, then checks F1-F4 through the API and the headless-Chrome browser script. It
cleans up the fresh container and volume and stops the data services without removing volumes.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from datetime import UTC, datetime
from pathlib import Path
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.superset_dashboards import Client, export_problems, position_charts  # noqa: E402

ZIP = ROOT / "superset/exports/gamestream_dashboards_2026-10-23.zip"
REFERENCE = ROOT / "bench/dashboard_filters_2026-10-23.json"
COMPOSE = [
    "docker",
    "compose",
    "-p",
    "gamestream-full",
    "-f",
    str(ROOT / "compose/compose.yaml"),
    "--profile",
    "lakehouse",
]
DATA_SERVICES = ["minio", "metastore-db", "trino", "clickhouse"]
IMAGE = "gamestream-superset:reimport-20261224"
CONTAINER = "gs-reimport-superset"
VOLUME = "gs_reimport_superset_home"
NETWORK = "gamestream-full_game"
PORT = 18089
BASE = f"http://127.0.0.1:{PORT}"
PASSWORDS = {"databases/GameStream_ClickHouse.yaml": "local-demo-only"}
DEFAULT_RANGE = "2026-01-01T00:00:00 : 2026-02-04T00:00:00"
FEB1_RANGE = "2026-02-01T00:00:00 : 2026-02-02T00:00:00"
START_COMMAND = (
    "superset db upgrade && (superset fab create-admin --username admin --firstname Local "
    "--lastname Admin --email admin@example.invalid --password local-demo-only || true) && "
    "superset init && superset run -h 0.0.0.0 -p 8088"
)
READY_SECONDS = 300


class Invalid(Exception):
    """Set-up broke before the import request was sent."""


class _Stop(Exception):
    """A scored version 2 attempt that cannot continue (no export was written)."""


# ---------- pure evaluation (unit-tested) ----------


def expected_counts(reference: dict) -> dict[str, dict[str, int]]:
    """Per chart name: the 23 October row count at the default range and for 1 February only."""
    return {
        name: {"default": chart["default_range"]["rows"], "feb1": chart["feb_1_only"]["rows"]}
        for name, chart in reference["charts"].items()
    }


def expected_layout(reference: dict) -> dict[str, dict]:
    """Per dashboard title: its filter ID and chart count from the 23 October build."""
    return {
        title: {"filter_id": d["date_filter"], "charts": d["charts"]}
        for title, d in reference["builder"]["dashboards"].items()
    }


def check_f1(
    status: int,
    counts: dict[str, int],
    dashboard_titles: list[str],
    chart_names: list[str],
    reference: dict,
) -> dict:
    want_titles = sorted(expected_layout(reference))
    want_charts = sorted(expected_counts(reference))
    problems = []
    if status != 200:
        problems.append(f"import returned HTTP {status}")
    want = {"dashboards": 2, "charts": 7, "datasets": 7, "databases": 2}
    for kind, n in want.items():
        if counts.get(kind) != n:
            problems.append(f"{kind}: {counts.get(kind)} != {n}")
    if sorted(dashboard_titles) != want_titles:
        problems.append(f"dashboard titles {sorted(dashboard_titles)}")
    if sorted(chart_names) != want_charts:
        problems.append(f"chart names {sorted(chart_names)}")
    return {"ok": not problems, "problems": problems}


def check_f2(dashboards: dict[str, dict], reference: dict) -> dict:
    """dashboards: title -> {"metadata": json_metadata, "chart_ids": [ids on that dashboard]}."""
    problems = []
    for title, want in expected_layout(reference).items():
        got = dashboards.get(title)
        if got is None:
            problems.append(f"{title}: missing")
            continue
        filters = got["metadata"].get("native_filter_configuration", [])
        if len(filters) != 1:
            problems.append(f"{title}: {len(filters)} native filters")
            continue
        f = filters[0]
        if f.get("id") != want["filter_id"]:
            problems.append(f"{title}: filter id {f.get('id')}")
        if f.get("filterType") != "filter_time":
            problems.append(f"{title}: filter type {f.get('filterType')}")
        value = (f.get("defaultDataMask") or {}).get("filterState", {}).get("value")
        if value != DEFAULT_RANGE:
            problems.append(f"{title}: default {value!r}")
        scope = f.get("scope") or {}
        if scope.get("rootPath") != ["ROOT_ID"] or scope.get("excluded"):
            problems.append(f"{title}: scope {scope}")
        # Superset 4.1.2's importer does not remap chartsInScope (update_id_refs fixes targets and
        # scope.excluded only), so this holds only if the stored IDs match the new chart IDs.
        if sorted(f.get("chartsInScope") or []) != sorted(got["chart_ids"]):
            problems.append(f"{title}: scope {f.get('chartsInScope')} vs charts {got['chart_ids']}")
        if len(got["chart_ids"]) != want["charts"]:
            problems.append(f"{title}: {len(got['chart_ids'])} charts")
    return {"ok": not problems, "problems": problems}


def check_view(
    summary: dict,
    names_by_id: dict[int, str],
    want_range: str,
    which: str,
    reference: dict,
    want_charts: int,
) -> dict:
    """One browser summary (F3 with which='default', F4 with which='feb1')."""
    counts = expected_counts(reference)
    problems = []
    if summary.get("charts") != want_charts or summary.get("rendered") != want_charts:
        problems.append(
            f"drew {summary.get('rendered')}/{summary.get('charts')}, want {want_charts}"
        )
    if summary.get("error_alerts") != 0:
        problems.append(f"{summary.get('error_alerts')} error alerts")
    data = summary.get("chart_data") or []
    seen = set()
    for item in data:
        name = names_by_id.get(item.get("slice_id"))
        if name is None:
            problems.append(f"unknown slice {item.get('slice_id')}")
            continue
        seen.add(name)
        if item.get("time_range") != want_range:
            problems.append(f"{name}: range {item.get('time_range')!r}")
        if item.get("status") != "success" or item.get("error"):
            problems.append(f"{name}: status {item.get('status')} {item.get('error')}")
        if item.get("rowcount") != counts[name][which]:
            problems.append(f"{name}: rows {item.get('rowcount')} != {counts[name][which]}")
    if len(seen) != want_charts or len(data) != want_charts:
        problems.append(f"{len(data)} chart requests for {len(seen)} charts, want {want_charts}")
    return {"ok": not problems, "problems": problems}


def check_e1(
    builder_exit: int, archive: bytes | None, builder_report: dict | None, reference: dict
) -> dict:
    """Version 2's export criterion: one UUID-bearing layout entry per chart, no appended row,
    and the builder's row counts equal to the 23 October ones."""
    problems = []
    if builder_exit != 0:
        problems.append(f"builder exited {builder_exit}")
    if archive is None:
        return {"ok": False, "problems": [*problems, "no export written"]}
    problems += export_problems(archive)
    want = {title: d["charts"] for title, d in expected_layout(reference).items()}
    with ZipFile(io.BytesIO(archive)) as zf:
        for name in zf.namelist():
            if "/dashboards/" not in name:
                continue
            text = zf.read(name).decode()
            title = next((t for t in want if f"dashboard_title: {t}" in text), None)
            position = text.split("\nposition:\n", 1)[1].split("\nmetadata:\n", 1)[0]
            entries = position_charts("\n" + position + "\n")
            if title is None or len(entries) != want[title]:
                problems.append(f"{name}: {len(entries)} chart entries for {title!r}")
            if "ROW-N-" in position:
                problems.append(f"{name}: exporter appended a row")
    counts = expected_counts(reference)
    charts = (builder_report or {}).get("charts", {})
    for chart_name, want_rows in counts.items():
        got = charts.get(chart_name, {})
        if got.get("rows") != want_rows["default"]:
            problems.append(f"{chart_name}: builder default rows {got.get('rows')}")
        if (got.get("compare") or {}).get("rows") != want_rows["feb1"]:
            problems.append(f"{chart_name}: builder 1 February rows {got.get('compare')}")
    return {"ok": not problems, "problems": problems}


def verdict(criteria: dict[str, dict]) -> str:
    return "pass" if all(c["ok"] for c in criteria.values()) else "fail"


# ---------- running ----------


def run(cmd: list[str], check: bool = True, **kw) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, check=check, text=True, capture_output=True, **kw)


def free_gib() -> float:
    return round(shutil.disk_usage("/").free / 2**30, 2)


def wait_http(url: str, ok, seconds: int) -> bool:
    deadline = time.time() + seconds
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=5) as response:
                if ok(response.read()):
                    return True
        except (urllib.error.URLError, OSError, ValueError):
            pass
        time.sleep(3)
    return False


def multipart_import(client: Client, zip_path: Path) -> tuple[int, str]:
    boundary = uuid.uuid4().hex
    parts = []

    def field(name: str, value: str) -> None:
        parts.append(
            f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n'
            f"{value}\r\n".encode()
        )

    parts.append(
        f'--{boundary}\r\nContent-Disposition: form-data; name="formData"; '
        f'filename="{zip_path.name}"\r\nContent-Type: application/zip\r\n\r\n'.encode()
        + zip_path.read_bytes()
        + b"\r\n"
    )
    field("overwrite", "false")
    field("passwords", json.dumps(PASSWORDS))
    body = b"".join(parts) + f"--{boundary}--\r\n".encode()
    headers = {k: v for k, v in client.headers.items() if k != "Content-Type"}
    headers["Content-Type"] = f"multipart/form-data; boundary={boundary}"
    request = urllib.request.Request(
        BASE + "/api/v1/dashboard/import/", data=body, method="POST", headers=headers
    )
    try:
        with client.opener.open(request, timeout=300) as response:
            return response.status, response.read().decode()[:400]
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()[:800]


def listing(client: Client, resource: str) -> list[dict]:
    return client.call("GET", f"/api/v1/{resource}/?q=(page_size:100)")["result"]


def object_counts(client: Client) -> dict[str, int]:
    return {
        kind: client.call("GET", f"/api/v1/{kind[:-1]}/?q=(page_size:1)")["count"]
        for kind in ("dashboards", "charts", "datasets", "databases")
    }


def browser(dash_id: int, filter_id: str, png: Path, out: Path, time_range: str | None) -> dict:
    env = {**os.environ, "SUPERSET_BASE": BASE, "FILTER_ID": filter_id}
    cmd = [
        "node",
        str(ROOT / "scripts/superset_browser_check.mjs"),
        str(dash_id),
        str(png),
        str(out),
    ]
    if time_range:
        cmd.append(time_range)
    result = run(cmd, check=False, env=env, timeout=300)
    if result.returncode != 0:
        return {
            "error": result.stderr[-800:],
            "charts": None,
            "rendered": None,
            "error_alerts": None,
            "chart_data": [],
        }
    return json.loads(out.read_text())


def cleanup(log: list[str]) -> None:
    for cmd in (
        ["docker", "rm", "-f", CONTAINER],
        ["docker", "volume", "rm", VOLUME],
        [*COMPOSE, "stop", "superset", *DATA_SERVICES],
    ):
        result = run(cmd, check=False)
        log.append(f"{' '.join(cmd[-3:])}: exit {result.returncode}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--label", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--shots", type=Path, default=ROOT / "superset/exports")
    parser.add_argument("--shot-suffix", default="reimport_2026-12-24")
    parser.add_argument(
        "--build-export",
        type=Path,
        help="Version 2: write a new export with the fixed builder first, then import it",
    )
    args = parser.parse_args()
    if args.out.exists():
        raise SystemExit(f"refusing to overwrite {args.out}")
    if args.build_export and args.build_export.exists():
        raise SystemExit(f"refusing to overwrite {args.build_export}")
    zip_path = (args.build_export or ZIP).resolve()
    v2 = args.build_export is not None
    reference = json.loads(REFERENCE.read_text())
    commit = run(["git", "-C", str(ROOT), "rev-parse", "HEAD"]).stdout.strip()
    dirty = run(["git", "-C", str(ROOT), "status", "--porcelain", "--untracked-files=no"]).stdout
    evidence: dict = {
        "what": "P03 fresh Superset re-import of the 23 October dashboard export",
        "protocol": "docs/SUPERSET_REIMPORT_PROTOCOL" + ("_V2.md" if v2 else ".md"),
        "label": args.label,
        "project_commit": commit,
        "tracked_tree_clean": not dirty,
        "started_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "free_gib_start": free_gib(),
        "zip": str(zip_path.relative_to(ROOT)),
        "source_note": (
            "Read before the run in the built image: Superset 4.1.2's dashboard importer "
            "(commands/dashboard/importers/v1/utils.py, update_id_refs) remaps native "
            "filter targets and scope.excluded to new IDs but leaves chartsInScope as "
            "exported. F2 compares chartsInScope with the charts actually on each "
            "imported dashboard."
        ),
    }
    log: list[str] = []
    scored = False
    try:
        if dirty:
            raise Invalid("tracked tree not clean")
        if evidence["free_gib_start"] < 20:
            raise Invalid("free disk below the 20 GiB Docker gate")
        if run(["docker", "ps", "-a", "-q", "-f", f"name=^{CONTAINER}$"]).stdout.strip():
            raise Invalid(f"container {CONTAINER} already exists")
        if run(["docker", "volume", "ls", "-q", "-f", f"name=^{VOLUME}$"]).stdout.strip():
            raise Invalid(f"volume {VOLUME} already exists")
        up = run([*COMPOSE, "up", "-d", *DATA_SERVICES], check=False)
        log.append(f"compose up: exit {up.returncode} {up.stderr[-300:]}")
        if up.returncode:
            raise Invalid("data services did not start")
        if not wait_http(
            "http://127.0.0.1:18123/ping", lambda b: b.strip() == b"Ok.", READY_SECONDS
        ):
            raise Invalid("ClickHouse not ready in 5 minutes")
        if not wait_http(
            "http://127.0.0.1:18082/v1/info",
            lambda b: json.loads(b).get("starting") is False,
            READY_SECONDS,
        ):
            raise Invalid("Trino not ready in 5 minutes")
        criteria: dict[str, dict] = {}
        if v2:
            up = run([*COMPOSE, "up", "-d", "superset"], check=False)
            log.append(f"original superset up: exit {up.returncode} {up.stderr[-300:]}")
            if up.returncode or not wait_http(
                "http://127.0.0.1:18088/health", lambda b: b.strip() == b"OK", READY_SECONDS
            ):
                raise Invalid("original Superset not healthy in 5 minutes")
            builder = run(
                [
                    sys.executable,
                    str(ROOT / "scripts/superset_dashboards.py"),
                    "--compare-range",
                    FEB1_RANGE,
                    "--out",
                    str(zip_path),
                ],
                check=False,
                timeout=900,
            )
            stop = run([*COMPOSE, "stop", "superset"], check=False)
            log.append(f"original superset stop: exit {stop.returncode}")
            evidence["build"] = {"exit": builder.returncode, "stderr_tail": builder.stderr[-1500:]}
            report = json.loads(builder.stdout) if builder.returncode == 0 else None
            evidence["build"]["report"] = report
            if builder.returncode and "export layout is not self-contained" not in builder.stderr:
                raise Invalid("builder failed before writing the export")
            scored = True
            archive = zip_path.read_bytes() if zip_path.exists() else None
            evidence["zip_bytes"] = len(archive) if archive else None
            criteria["E1"] = check_e1(builder.returncode, archive, report, reference)
            if archive is None:
                evidence["criteria"] = criteria
                evidence["outcome"] = "fail"
                raise _Stop
        else:
            evidence["zip_bytes"] = zip_path.stat().st_size
        built = run(["docker", "build", "-t", IMAGE, str(ROOT / "compose/superset")], check=False)
        log.append(f"build: exit {built.returncode} {built.stderr[-300:]}")
        if built.returncode:
            raise Invalid("Superset image did not build")
        started = run(
            [
                "docker",
                "run",
                "-d",
                "--name",
                CONTAINER,
                "--network",
                NETWORK,
                "-p",
                f"127.0.0.1:{PORT}:8088",
                "-v",
                f"{VOLUME}:/app/superset_home",
                "-e",
                "SUPERSET_SECRET_KEY=gamestream-reimport-local-demo-only",
                IMAGE,
                "sh",
                "-c",
                START_COMMAND,
            ],
            check=False,
        )
        log.append(f"run: exit {started.returncode} {started.stderr[-300:]}")
        if started.returncode:
            raise Invalid("fresh Superset container did not start")
        if not wait_http(BASE + "/health", lambda b: b.strip() == b"OK", READY_SECONDS):
            raise Invalid("fresh Superset not healthy in 5 minutes")
        client = None
        for _ in range(20):  # admin is created just before `superset run`; allow init to finish
            try:
                client = Client(BASE)
                client.login("admin", "local-demo-only")
                break
            except RuntimeError:
                client = None
                time.sleep(3)
        if client is None:
            raise Invalid("could not log in to the fresh Superset")
        before = object_counts(client)
        evidence["before_import"] = before
        if any(before.values()):
            raise Invalid(f"fresh instance not empty: {before}")

        scored = True
        status, body = multipart_import(client, zip_path)
        evidence["import"] = {"status": status, "body": body}
        counts = object_counts(client)
        dashboards = listing(client, "dashboard")
        charts = listing(client, "chart")
        names_by_id = {c["id"]: c["slice_name"] for c in charts}
        evidence["after_import"] = {
            "counts": counts,
            "dashboards": {d["dashboard_title"]: d["id"] for d in dashboards},
            "charts": {c["slice_name"]: c["id"] for c in charts},
        }
        criteria["F1"] = check_f1(
            status,
            counts,
            [d["dashboard_title"] for d in dashboards],
            list(names_by_id.values()),
            reference,
        )
        detail = {}
        for d in dashboards:
            meta = json.loads(
                client.call("GET", f"/api/v1/dashboard/{d['id']}")["result"].get("json_metadata")
                or "{}"
            )
            on_dash = client.call("GET", f"/api/v1/dashboard/{d['id']}/charts")["result"]
            detail[d["dashboard_title"]] = {
                "id": d["id"],
                "metadata": meta,
                "chart_ids": [c["id"] for c in on_dash],
            }
        criteria["F2"] = check_f2(detail, reference)
        evidence["filters"] = {
            t: v["metadata"].get("native_filter_configuration") for t, v in detail.items()
        }
        layout = expected_layout(reference)
        views = {}
        scratch = Path(tempfile.mkdtemp(prefix="gs_reimport_"))
        f3, f4 = [], []
        for title, d in detail.items():
            slug = "live_operations" if "live" in title else "product_analytics"
            fid = layout.get(title, {}).get("filter_id", "")
            want = layout.get(title, {}).get("charts", 0)
            for which, rng, bucket in (("default", None, f3), ("feb1", FEB1_RANGE, f4)):
                suffix = "" if which == "default" else "_feb01"
                png = args.shots / f"{slug}{suffix}_{args.shot_suffix}.png"
                summary = browser(d["id"], fid, png, scratch / f"{slug}_{which}.json", rng)
                summary["screenshot"] = str(png.relative_to(ROOT))
                views[f"{slug}_{which}"] = summary
                result = check_view(
                    summary, names_by_id, rng or DEFAULT_RANGE, which, reference, want
                )
                bucket.append({title: result})
        evidence["ui_check"] = views
        criteria["F3"] = {"ok": all(next(iter(r.values()))["ok"] for r in f3), "per_dashboard": f3}
        criteria["F4"] = {"ok": all(next(iter(r.values()))["ok"] for r in f4), "per_dashboard": f4}
        evidence["criteria"] = criteria
        evidence["outcome"] = verdict(criteria)
    except _Stop:
        pass
    except Invalid as reason:
        evidence["outcome"] = "invalid"
        evidence["invalid_reason"] = str(reason)
    except Exception as error:  # noqa: BLE001 - record anything after the import as a failure
        evidence["outcome"] = "fail" if scored else "invalid"
        evidence["error"] = repr(error)
    finally:
        logs = run(["docker", "logs", "--tail", "60", CONTAINER], check=False)
        evidence["superset_log_tail"] = (logs.stdout + logs.stderr)[-4000:]
        cleanup(log)
        evidence["log"] = log
        evidence["free_gib_end"] = free_gib()
        evidence["finished_utc"] = datetime.now(UTC).isoformat(timespec="seconds")
        args.out.write_text(json.dumps(evidence, indent=2) + "\n")
    print(
        json.dumps(
            {
                "outcome": evidence["outcome"],
                **{k: v["ok"] for k, v in evidence.get("criteria", {}).items()},
            }
        )
    )
    return 0 if evidence["outcome"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
