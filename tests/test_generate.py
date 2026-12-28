import csv
import json
from datetime import date
from pathlib import Path

import pytest

from datapulse.generate import (
    BAD_EVENT_TYPES,
    BAD_ORDER_TYPES,
    GeneratorConfig,
    generate_dataset,
)


def _make_config(tmp_path: Path, **overrides: object) -> GeneratorConfig:
    params: dict[str, object] = {
        "out_dir": tmp_path / "raw",
        "days": 2,
        "sessions_per_day": 200,
        "users": 120,
        "products": 30,
        "seed": 11,
        "duplicate_rate": 0.05,
        "late_rate": 0.08,
        "bad_rate": 0.03,
        "end_date": date(2026, 12, 20),
    }
    params.update(overrides)
    return GeneratorConfig(**params)  # type: ignore[arg-type]


def _raw_files(raw: Path) -> dict[str, bytes]:
    files: dict[str, bytes] = {}
    for path in sorted(raw.rglob("*")):
        if path.is_file() and path.name != "_manifest.json":
            key = path.relative_to(raw).as_posix()
            files[key] = path.read_bytes()
    return files


def test_generates_partitioned_raw_layers(tmp_path: Path) -> None:
    config = _make_config(tmp_path)
    manifest = generate_dataset(config)
    raw = config.out_dir

    assert manifest["start_date"] == "2026-12-19"
    assert manifest["end_date"] == "2026-12-20"
    assert manifest["dimensions"] == {"users": 120, "products": 30}
    assert manifest["days"] == 2
    assert manifest["events"]["partitions"] == 2

    assert (raw / "users" / "users.csv").exists()
    assert (raw / "products" / "products.csv").exists()
    assert (raw / "_manifest.json").exists()

    for partition in manifest["partitions"]:
        day = partition["date"]
        event_file = raw / "events" / f"dt={day}" / "part-00000.jsonl"
        order_file = raw / "orders" / f"dt={day}" / "part-00000.csv"
        assert event_file.exists()
        assert order_file.exists()

        event_lines = event_file.read_text(encoding="utf-8").splitlines()
        assert len(event_lines) == partition["events_raw_rows"]

        with order_file.open(encoding="utf-8", newline="") as handle:
            order_rows = list(csv.DictReader(handle))
        assert len(order_rows) == partition["orders_raw_rows"]

    events = manifest["events"]
    assert events["total_raw_rows"] == (
        events["valid_events"] + events["duplicate_rows"] + events["total_bad_rows"]
    )
    orders = manifest["orders"]
    assert orders["total_raw_rows"] == (
        orders["clean_rows"] + orders["duplicate_rows"] + orders["total_bad_rows"]
    )
    assert orders["paid_rows"] + orders["cancelled_rows"] == orders["clean_rows"]


def test_injects_all_dirty_data_categories(tmp_path: Path) -> None:
    config = _make_config(tmp_path)
    manifest = generate_dataset(config)

    events = manifest["events"]
    orders = manifest["orders"]
    assert events["duplicate_rows"] > 0
    assert events["late_events"] > 0
    assert events["total_bad_rows"] > 0
    assert set(events["bad_rows"]) == set(BAD_EVENT_TYPES)
    assert all(count >= 1 for count in events["bad_rows"].values())

    assert orders["duplicate_rows"] > 0
    assert orders["total_bad_rows"] > 0
    assert set(orders["bad_rows"]) == set(BAD_ORDER_TYPES)
    assert all(count >= 1 for count in orders["bad_rows"].values())

    # A late event must have an event_time date earlier than its landing day.
    late_found = False
    for event_file in (config.out_dir / "events").glob("dt=*/part-00000.jsonl"):
        landing_day = event_file.parent.name.split("=", maxsplit=1)[1]
        for line in event_file.read_text(encoding="utf-8").splitlines():
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            event_time = event.get("event_time")
            if (
                isinstance(event_time, str)
                and event.get("event_type") in {"page_view", "product_view"}
                and event_time[:10] < landing_day
            ):
                late_found = True
                break
    assert late_found


def test_zero_rates_produce_only_valid_rows(tmp_path: Path) -> None:
    config = _make_config(
        tmp_path, duplicate_rate=0.0, late_rate=0.0, bad_rate=0.0
    )
    manifest = generate_dataset(config)

    events = manifest["events"]
    orders = manifest["orders"]
    assert events["duplicate_rows"] == 0
    assert events["late_events"] == 0
    assert events["total_bad_rows"] == 0
    assert all(count == 0 for count in events["bad_rows"].values())
    assert events["total_raw_rows"] == events["valid_events"]

    assert orders["duplicate_rows"] == 0
    assert orders["total_bad_rows"] == 0
    assert all(count == 0 for count in orders["bad_rows"].values())
    assert orders["total_raw_rows"] == orders["clean_rows"]

    for event_file in (config.out_dir / "events").glob("dt=*/part-00000.jsonl"):
        for line in event_file.read_text(encoding="utf-8").splitlines():
            event = json.loads(line)
            assert event["event_type"] in {
                "page_view",
                "product_view",
                "add_to_cart",
                "checkout_started",
                "order_paid",
            }
            for field in (
                "event_id",
                "event_type",
                "event_time",
                "user_id",
                "session_id",
            ):
                assert event[field] not in (None, "")


def test_same_seed_is_deterministic(tmp_path: Path) -> None:
    first = _make_config(tmp_path / "a")
    second = _make_config(tmp_path / "b")
    manifest_a = generate_dataset(first)
    manifest_b = generate_dataset(second)

    assert _raw_files(first.out_dir) == _raw_files(second.out_dir)
    assert manifest_a["events"] == manifest_b["events"]
    assert manifest_a["orders"] == manifest_b["orders"]


@pytest.mark.parametrize(
    "overrides",
    [
        {"days": 0},
        {"sessions_per_day": 0},
        {"users": 0},
        {"products": 0},
        {"duplicate_rate": 1.1},
        {"late_rate": -0.1},
        {"bad_rate": 2.0},
    ],
)
def test_invalid_config_is_rejected(
    tmp_path: Path, overrides: dict[str, object]
) -> None:
    with pytest.raises(ValueError):
        _make_config(tmp_path, **overrides)
