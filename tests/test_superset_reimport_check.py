"""Pure evaluation in the fresh-Superset re-import checker (no server needed)."""

import copy
import json
from pathlib import Path

from scripts.superset_reimport_check import (
    DEFAULT_RANGE,
    FEB1_RANGE,
    check_e1,
    check_f1,
    check_f2,
    check_view,
    expected_counts,
    expected_layout,
    verdict,
)

REFERENCE = json.loads(
    (Path(__file__).resolve().parents[1] / "bench/dashboard_filters_2026-10-23.json").read_text()
)
LIVE = "GameStream live operations (ClickHouse)"
PRODUCT = "GameStream product analytics (Trino)"
NAMES = {
    1: "Events per minute",
    2: "Active users per minute",
    3: "Purchase rate per minute",
    4: "Purchase funnel by day",
    5: "D1 and D7 retention",
    6: "Game leaderboard by purchases",
    7: "DAU, WAU and MAU",
}


def test_reference_values_are_the_23_october_ones():
    counts = expected_counts(REFERENCE)
    assert counts["Events per minute"] == {"default": 48939, "feb1": 1425}
    assert counts["DAU, WAU and MAU"] == {"default": 34, "feb1": 1}
    assert expected_layout(REFERENCE)[PRODUCT] == {
        "filter_id": "NATIVE_FILTER-gamestream-date-2",
        "charts": 4,
    }


def good_f1():
    return dict(
        status=200,
        counts={"dashboards": 2, "charts": 7, "datasets": 7, "databases": 2},
        dashboard_titles=[LIVE, PRODUCT],
        chart_names=list(NAMES.values()),
        reference=REFERENCE,
    )


def test_f1_passes_and_fails():
    assert check_f1(**good_f1())["ok"]
    bad = good_f1() | {"status": 422}
    assert not check_f1(**bad)["ok"]
    extra = good_f1()
    extra["counts"] = extra["counts"] | {"databases": 3}
    assert not check_f1(**extra)["ok"]


def dashboard(filter_id, chart_ids, scope_ids=None, default=DEFAULT_RANGE):
    return {
        "metadata": {
            "native_filter_configuration": [
                {
                    "id": filter_id,
                    "filterType": "filter_time",
                    "defaultDataMask": {"filterState": {"value": default}},
                    "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                    "chartsInScope": chart_ids if scope_ids is None else scope_ids,
                }
            ]
        },
        "chart_ids": chart_ids,
    }


def test_f2_requires_filter_id_default_and_scope():
    good = {
        LIVE: dashboard("NATIVE_FILTER-gamestream-date-1", [1, 2, 3]),
        PRODUCT: dashboard("NATIVE_FILTER-gamestream-date-2", [4, 5, 6, 7]),
    }
    assert check_f2(good, REFERENCE)["ok"]
    stale = copy.deepcopy(good)
    stale[PRODUCT] = dashboard("NATIVE_FILTER-gamestream-date-2", [11, 12, 13, 14], [4, 5, 6, 7])
    assert not check_f2(stale, REFERENCE)["ok"]
    wrong_default = copy.deepcopy(good)
    wrong_default[LIVE] = dashboard(
        "NATIVE_FILTER-gamestream-date-1", [1, 2, 3], default="No filter"
    )
    assert not check_f2(wrong_default, REFERENCE)["ok"]


def view(rows, rng=DEFAULT_RANGE, rendered=3):
    return {
        "charts": 3,
        "rendered": rendered,
        "error_alerts": 0,
        "chart_data": [
            {"slice_id": i, "time_range": rng, "status": "success", "rowcount": r}
            for i, r in rows.items()
        ],
    }


def test_view_matches_counts_by_name():
    ok = view({1: 48939, 2: 48939, 3: 48939})
    assert check_view(ok, NAMES, DEFAULT_RANGE, "default", REFERENCE, 3)["ok"]
    feb = view({1: 1425, 2: 1425, 3: 1425}, FEB1_RANGE)
    assert check_view(feb, NAMES, FEB1_RANGE, "feb1", REFERENCE, 3)["ok"]
    assert not check_view(
        view({1: 48939, 2: 48939, 3: 1}), NAMES, DEFAULT_RANGE, "default", REFERENCE, 3
    )["ok"]
    assert not check_view(
        view({1: 48939, 2: 48939, 3: 48939}, rendered=2),
        NAMES,
        DEFAULT_RANGE,
        "default",
        REFERENCE,
        3,
    )["ok"]
    assert not check_view(
        view({1: 48939, 2: 48939}), NAMES, DEFAULT_RANGE, "default", REFERENCE, 3
    )["ok"]
    assert not check_view(ok, NAMES, FEB1_RANGE, "default", REFERENCE, 3)["ok"]


def test_verdict():
    assert verdict({"F1": {"ok": True}, "F2": {"ok": True}}) == "pass"
    assert verdict({"F1": {"ok": True}, "F2": {"ok": False}}) == "fail"


def test_e1_rejects_the_23_october_export_and_wrong_counts():
    archive = (
        Path(__file__).resolve().parents[1]
        / "superset/exports/gamestream_dashboards_2026-10-23.zip"
    ).read_bytes()
    report = {
        "charts": {
            name: {"rows": c["default"], "compare": {"rows": c["feb1"]}}
            for name, c in expected_counts(REFERENCE).items()
        }
    }
    result = check_e1(0, archive, report, REFERENCE)
    assert not result["ok"]
    assert any("appended a row" in p for p in result["problems"])
    assert any("6 chart entries" in p for p in result["problems"])
    assert not check_e1(1, None, None, REFERENCE)["ok"]
