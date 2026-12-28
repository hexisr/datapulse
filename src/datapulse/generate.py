"""Synthetic e-commerce data generator.

The generator produces three raw sources under ``out_dir``:

* ``users/users.csv`` and ``products/products.csv`` — clean dimensions
* ``events/dt=YYYY-MM-DD/part-00000.jsonl`` — clickstream events
* ``orders/dt=YYYY-MM-DD/part-00000.csv`` — order/payment facts

It deliberately injects realistic data problems (duplicates, late-arriving
events, malformed lines, missing fields, orphan users, bad amounts, ...) so the
downstream quality engine and transformations can be tested against known
failure modes. A manifest records exactly how many problems were injected.
"""

from __future__ import annotations

import csv
import json
import random
import shutil
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any

_CN_TZ = timezone(timedelta(hours=8))

EVENT_FIELDS: tuple[str, ...] = (
    "event_id",
    "event_type",
    "event_time",
    "user_id",
    "session_id",
    "device",
    "channel",
    "page",
    "product_id",
    "order_id",
)

ORDER_FIELDS: tuple[str, ...] = (
    "order_id",
    "user_id",
    "session_id",
    "product_id",
    "quantity",
    "unit_price_cents",
    "discount_cents",
    "order_amount_cents",
    "status",
    "created_at",
    "paid_at",
    "payment_method",
)

USER_FIELDS: tuple[str, ...] = (
    "user_id",
    "signup_date",
    "city",
    "age_group",
    "acquisition_channel",
)

PRODUCT_FIELDS: tuple[str, ...] = (
    "product_id",
    "product_name",
    "category",
    "list_price_cents",
    "cost_cents",
    "is_active",
)

BAD_EVENT_TYPES: tuple[str, ...] = (
    "future_event_time",
    "invalid_event_type",
    "malformed_json",
    "missing_event_id",
    "missing_event_time",
    "missing_event_type",
    "missing_product_id",
    "missing_user_id",
    "orphan_user",
)

BAD_ORDER_TYPES: tuple[str, ...] = (
    "amount_mismatch",
    "negative_quantity",
    "orphan_user",
    "paid_before_created",
    "paid_without_paid_at",
    "unknown_status",
)

_CITIES: tuple[str, ...] = (
    "北京",
    "上海",
    "广州",
    "深圳",
    "杭州",
    "成都",
    "武汉",
    "南京",
    "西安",
    "重庆",
    "苏州",
    "天津",
    "长沙",
    "郑州",
    "青岛",
)
_AGE_GROUPS: tuple[str, ...] = ("18-24", "25-34", "35-44", "45-54", "55+")
_CHANNELS: tuple[str, ...] = ("organic", "paid_ads", "social", "referral", "email")
_CHANNEL_WEIGHTS: tuple[float, ...] = (0.42, 0.24, 0.16, 0.10, 0.08)
_DEVICES: tuple[str, ...] = ("web", "ios", "android")
_DEVICE_WEIGHTS: tuple[float, ...] = (0.56, 0.24, 0.20)
_HOUR_WEIGHTS: tuple[float, ...] = (
    0.4, 0.2, 0.15, 0.1, 0.1, 0.15, 0.3, 0.6, 0.9, 1.1, 1.2, 1.1,
    1.0, 1.0, 1.1, 1.1, 1.2, 1.3, 1.4, 1.6, 1.8, 1.6, 1.2, 0.8,
)
_PAGE_POOL: tuple[str, ...] = ("home", "category", "search", "campaign")
_CATEGORY_SPECS: dict[str, dict[str, Any]] = {
    "electronics": {
        "nouns": ("蓝牙耳机", "机械键盘", "无线鼠标", "桌面音箱", "移动电源"),
        "price_cents": (4900, 299900),
    },
    "home": {
        "nouns": ("香薰机", "收纳盒", "保温杯", "台灯", "抱枕"),
        "price_cents": (1900, 39900),
    },
    "apparel": {
        "nouns": ("连帽卫衣", "休闲长裤", "运动外套", "帆布鞋", "双肩包"),
        "price_cents": (2900, 99900),
    },
    "beauty": {
        "nouns": ("洁面乳", "保湿精华", "护手霜", "口红", "洗发水"),
        "price_cents": (1900, 59900),
    },
    "grocery": {
        "nouns": ("坚果礼盒", "挂耳咖啡", "燕麦片", "运动饮料", "零食组合"),
        "price_cents": (900, 19900),
    },
    "books": {
        "nouns": ("编程入门", "数据思维", "设计心理学", "经济学讲义", "历史随笔"),
        "price_cents": (1900, 12900),
    },
}
_BRANDS: tuple[str, ...] = ("星河", "云杉", "北岸", "山野", "拾光", "若水", "知白", "远山")
_MODIFIERS: tuple[str, ...] = ("轻量", "经典", "便携", "智能", "极简", "专业", "舒适", "旗舰")
_PAYMENT_METHODS: tuple[str, ...] = ("alipay", "wechat_pay", "card")


@dataclass(frozen=True, slots=True)
class GeneratorConfig:
    """Configuration for :func:`generate_dataset`."""

    out_dir: Path
    days: int = 7
    sessions_per_day: int = 2000
    users: int = 2000
    products: int = 300
    seed: int = 42
    duplicate_rate: float = 0.01
    late_rate: float = 0.01
    bad_rate: float = 0.002
    end_date: date = field(default_factory=date.today)

    def __post_init__(self) -> None:
        if self.days < 1 or self.days > 366:
            raise ValueError("days must be between 1 and 366")
        for name in ("sessions_per_day", "users", "products"):
            if getattr(self, name) < 1:
                raise ValueError(f"{name} must be at least 1")
        for name in ("duplicate_rate", "late_rate", "bad_rate"):
            value = getattr(self, name)
            if not 0.0 <= value <= 1.0:
                raise ValueError(f"{name} must be between 0 and 1")


def _build_users(
    rng: random.Random, count: int, start_date: date
) -> list[dict[str, Any]]:
    users: list[dict[str, Any]] = []
    for idx in range(1, count + 1):
        signup = start_date - timedelta(days=rng.randint(1, 900))
        users.append(
            {
                "user_id": f"u_{idx:05d}",
                "signup_date": signup.isoformat(),
                "city": rng.choice(_CITIES),
                "age_group": rng.choices(
                    _AGE_GROUPS, weights=(0.24, 0.34, 0.22, 0.13, 0.07)
                )[0],
                "acquisition_channel": rng.choices(_CHANNELS, weights=_CHANNEL_WEIGHTS)[0],
            }
        )
    return users


def _build_products(rng: random.Random, count: int) -> list[dict[str, Any]]:
    categories = list(_CATEGORY_SPECS)
    products: list[dict[str, Any]] = []
    for idx in range(1, count + 1):
        category = rng.choice(categories)
        spec = _CATEGORY_SPECS[category]
        low, high = spec["price_cents"]
        price_cents = rng.randrange(low, high + 1, 100) + rng.choice((0, 0, 0, 90))
        products.append(
            {
                "product_id": f"p_{idx:05d}",
                "product_name": (
                    f"{rng.choice(_BRANDS)} {rng.choice(_MODIFIERS)}"
                    f"{rng.choice(spec['nouns'])}"
                ),
                "category": category,
                "list_price_cents": price_cents,
                "cost_cents": int(price_cents * rng.uniform(0.45, 0.80)),
                "is_active": "true",
            }
        )
    return products


def _generate_day(
    day: date,
    config: GeneratorConfig,
    rng: random.Random,
    users: list[dict[str, Any]],
    products: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Simulate one landing day of sessions, events and orders."""

    compact = day.strftime("%Y%m%d")
    events: list[dict[str, Any]] = []
    orders: list[dict[str, Any]] = []
    event_seq = 0
    order_seq = 0

    for session_idx in range(1, config.sessions_per_day + 1):
        user = rng.choice(users)
        device = rng.choices(_DEVICES, weights=_DEVICE_WEIGHTS)[0]
        channel = rng.choices(_CHANNELS, weights=_CHANNEL_WEIGHTS)[0]
        session_id = f"s_{compact}_{session_idx:07d}"

        hour = rng.choices(range(23), weights=_HOUR_WEIGHTS[:23])[0]
        clock = datetime(
            day.year, day.month, day.day, hour, rng.randrange(50), rng.randrange(60),
            tzinfo=_CN_TZ,
        )

        def emit(
            event_type: str,
            event_time: datetime,
            page: str,
            product_id: str | None = None,
            order_id: str | None = None,
            *,
            _user_id: str = user["user_id"],
            _session_id: str = session_id,
            _device: str = device,
            _channel: str = channel,
        ) -> None:
            nonlocal event_seq
            event_seq += 1
            events.append(
                {
                    "event_id": f"evt_{compact}_{event_seq:07d}",
                    "event_type": event_type,
                    "event_time": event_time.isoformat(timespec="seconds"),
                    "user_id": _user_id,
                    "session_id": _session_id,
                    "device": _device,
                    "channel": _channel,
                    "page": page,
                    "product_id": product_id,
                    "order_id": order_id,
                }
            )

        def tick() -> datetime:
            nonlocal clock
            clock = clock + timedelta(seconds=rng.randint(2, 40))
            return clock

        emit("page_view", clock, rng.choice(_PAGE_POOL))
        if rng.random() < 0.35:
            emit("page_view", tick(), rng.choice(_PAGE_POOL[1:]))

        if rng.random() >= 0.72:
            continue

        viewed_products: list[dict[str, Any]] = []
        for _ in range(rng.choices((1, 2, 3), weights=(0.65, 0.25, 0.10))[0]):
            product = rng.choice(products)
            viewed_products.append(product)
            emit(
                "product_view", tick(), "product_detail",
                product_id=product["product_id"],
            )

        if rng.random() >= 0.33:
            continue

        product = rng.choice(viewed_products)
        quantity = rng.choices((1, 2, 3), weights=(0.70, 0.22, 0.08))[0]
        emit("add_to_cart", tick(), "cart", product_id=product["product_id"])

        if rng.random() >= 0.38:
            continue

        emit("checkout_started", tick(), "checkout", product_id=product["product_id"])
        if rng.random() >= 0.62:
            continue

        order_seq += 1
        order_id = f"ord_{compact}_{order_seq:07d}"
        created_at = clock
        paid_at: datetime | None = None
        status = "paid" if rng.random() < 0.88 else "cancelled"
        if status == "paid":
            paid_at = created_at + timedelta(seconds=rng.randint(5, 180))
            emit(
                "order_paid", paid_at, "checkout_success",
                product_id=product["product_id"], order_id=order_id,
            )
            clock = paid_at

        unit_price_cents = int(product["list_price_cents"])
        discount_rate = rng.choice((0.0, 0.0, 0.0, 0.05, 0.10, 0.15, 0.20))
        discount_cents = int(round(unit_price_cents * quantity * discount_rate))
        orders.append(
            {
                "order_id": order_id,
                "user_id": user["user_id"],
                "session_id": session_id,
                "product_id": product["product_id"],
                "quantity": quantity,
                "unit_price_cents": unit_price_cents,
                "discount_cents": discount_cents,
                "order_amount_cents": unit_price_cents * quantity - discount_cents,
                "status": status,
                "created_at": created_at.isoformat(timespec="seconds"),
                "paid_at": (
                    paid_at.isoformat(timespec="seconds") if paid_at is not None else None
                ),
                "payment_method": rng.choice(_PAYMENT_METHODS) if status == "paid" else None,
            }
        )

    return events, orders


def _corrupt_event(
    base: dict[str, Any],
    category: str,
    event_id: str,
    day: date,
) -> dict[str, Any] | str:
    event = dict(base)
    event["event_id"] = event_id
    if category == "malformed_json":
        raw = json.dumps(base, ensure_ascii=False, separators=(",", ":"))
        return raw[: max(10, len(raw) // 2)]
    if category == "missing_event_id":
        event.pop("event_id", None)
    elif category == "missing_event_type":
        event.pop("event_type", None)
    elif category == "missing_user_id":
        event.pop("user_id", None)
    elif category == "missing_event_time":
        event.pop("event_time", None)
    elif category == "invalid_event_type":
        event["event_type"] = "mystery_event"
    elif category == "orphan_user":
        event["user_id"] = "ghost_user_0001"
    elif category == "missing_product_id":
        event["event_type"] = "product_view"
        event["product_id"] = None
        event["page"] = "product_detail"
        event["order_id"] = None
    elif category == "future_event_time":
        future = datetime.combine(day + timedelta(days=3), time(12, 0, 0), tzinfo=_CN_TZ)
        event["event_time"] = future.isoformat(timespec="seconds")
    else:  # pragma: no cover - guarded by callers
        raise ValueError(f"unknown event corruption category: {category}")
    return event


def _corrupt_order(
    base: dict[str, Any],
    category: str,
    order_id: str,
    rng: random.Random,
) -> dict[str, Any]:
    order = dict(base)
    order["order_id"] = order_id
    if category == "amount_mismatch":
        order["order_amount_cents"] = int(order["order_amount_cents"]) + rng.choice(
            (50, 100, 300)
        )
    elif category == "negative_quantity":
        order["quantity"] = -abs(int(order["quantity"]))
    elif category == "orphan_user":
        order["user_id"] = "ghost_user_0001"
    elif category == "paid_before_created":
        created_at = datetime.fromisoformat(str(base["created_at"]))
        order["status"] = "paid"
        order["paid_at"] = (created_at - timedelta(minutes=rng.randint(5, 90))).isoformat(
            timespec="seconds"
        )
    elif category == "paid_without_paid_at":
        order["status"] = "paid"
        order["paid_at"] = None
    elif category == "unknown_status":
        order["status"] = "mystery_status"
    else:  # pragma: no cover - guarded by callers
        raise ValueError(f"unknown order corruption category: {category}")
    return order


def _write_csv(path: Path, fieldnames: tuple[str, ...], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: "" if row.get(key) is None else row[key] for key in fieldnames})


def _event_line(event: dict[str, Any]) -> str:
    return json.dumps(event, ensure_ascii=False, separators=(",", ":"))


def _write_jsonl(path: Path, lines: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for line in lines:
            handle.write(line + "\n")


def _write_manifest(out_dir: Path, manifest: dict[str, Any]) -> None:
    path = out_dir / "_manifest.json"
    path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


def generate_dataset(config: GeneratorConfig) -> dict[str, Any]:
    """Generate raw dimensions, events and orders, returning the manifest.

    The managed outputs under ``config.out_dir`` are replaced on every run, which
    makes ``datapulse generate`` repeatable with a fixed seed.
    """

    out_dir = Path(config.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    for managed in ("users", "products", "events", "orders"):
        target = out_dir / managed
        if target.exists():
            shutil.rmtree(target)
    manifest_path = out_dir / "_manifest.json"
    if manifest_path.exists():
        manifest_path.unlink()

    rng = random.Random(config.seed)
    start_date = config.end_date - timedelta(days=config.days - 1)
    users = _build_users(rng, config.users, start_date)
    products = _build_products(rng, config.products)
    _write_csv(out_dir / "users" / "users.csv", USER_FIELDS, users)
    _write_csv(out_dir / "products" / "products.csv", PRODUCT_FIELDS, products)

    event_bad_counts = dict.fromkeys(BAD_EVENT_TYPES, 0)
    order_bad_counts = dict.fromkeys(BAD_ORDER_TYPES, 0)
    remaining_event_bad = set(BAD_EVENT_TYPES)
    remaining_order_bad = set(BAD_ORDER_TYPES)
    partitions: list[dict[str, Any]] = []
    total_valid_events = 0
    total_late_events = 0
    total_event_duplicates = 0
    total_event_bad = 0
    total_order_clean = 0
    total_order_paid = 0
    total_order_cancelled = 0
    total_order_duplicates = 0
    total_order_bad = 0

    for offset in range(config.days):
        day = start_date + timedelta(days=offset)
        compact = day.strftime("%Y%m%d")
        valid_events, clean_orders = _generate_day(day, config, rng, users, products)
        total_valid_events += len(valid_events)
        total_order_clean += len(clean_orders)
        total_order_paid += sum(1 for order in clean_orders if order["status"] == "paid")
        total_order_cancelled += sum(
            1 for order in clean_orders if order["status"] == "cancelled"
        )

        # Late-arriving sessions: pick non-converting sessions and shift every
        # event in the session together by the same 1-3 days. Keeping a session
        # coherent on one event_date avoids artificial multi-day sessions and
        # keeps funnel counts consistent. Converting sessions are not shifted so
        # order_paid event times stay aligned with orders.paid_at.
        events_by_session: dict[str, list[dict[str, Any]]] = {}
        for event in valid_events:
            events_by_session.setdefault(str(event["session_id"]), []).append(event)
        for session_events in events_by_session.values():
            if any(e["event_type"] == "order_paid" for e in session_events):
                continue
            if rng.random() >= config.late_rate:
                continue
            delta = timedelta(days=rng.randint(1, 3))
            for event in session_events:
                shifted = datetime.fromisoformat(str(event["event_time"])) - delta
                event["event_time"] = shifted.isoformat(timespec="seconds")
                total_late_events += 1

        # Inject corrupted event rows. When bad_rate > 0 every corruption type
        # appears at least once across the dataset, then extra rows are sampled
        # proportionally so small test datasets stay deterministic and complete.
        bad_event_lines: list[str] = []
        if config.bad_rate > 0 and valid_events:
            planned = sorted(remaining_event_bad)
            remaining_event_bad.clear()
            extra = int(round(len(valid_events) * config.bad_rate))
            planned.extend(rng.choice(BAD_EVENT_TYPES) for _ in range(extra))
            for idx, category in enumerate(planned, start=1):
                base = rng.choice(valid_events)
                event_id = f"evt_{compact}_bad_{idx:06d}"
                corrupted = _corrupt_event(base, category, event_id, day)
                bad_event_lines.append(
                    corrupted if isinstance(corrupted, str) else _event_line(corrupted)
                )
                event_bad_counts[category] += 1
        total_event_bad += len(bad_event_lines)

        n_event_dup = int(round(len(valid_events) * config.duplicate_rate))
        event_lines = [_event_line(e) for e in valid_events]
        event_lines.extend(bad_event_lines)
        event_lines.extend(_event_line(rng.choice(valid_events)) for _ in range(n_event_dup))
        total_event_duplicates += n_event_dup
        _write_jsonl(
            out_dir / "events" / f"dt={day.isoformat()}" / "part-00000.jsonl",
            event_lines,
        )

        # Inject corrupted order rows, then exact duplicate rows.
        bad_orders: list[dict[str, Any]] = []
        if config.bad_rate > 0 and clean_orders:
            planned = sorted(remaining_order_bad)
            remaining_order_bad.clear()
            extra = int(round(len(clean_orders) * config.bad_rate))
            planned.extend(rng.choice(BAD_ORDER_TYPES) for _ in range(extra))
            for idx, category in enumerate(planned, start=1):
                base = rng.choice(clean_orders)
                order_id = f"ord_{compact}_bad_{idx:06d}"
                bad_orders.append(_corrupt_order(base, category, order_id, rng))
                order_bad_counts[category] += 1
        total_order_bad += len(bad_orders)

        n_order_dup = int(round(len(clean_orders) * config.duplicate_rate))
        order_rows = [*clean_orders, *bad_orders]
        order_rows.extend(rng.choice(clean_orders) for _ in range(n_order_dup))
        total_order_duplicates += n_order_dup
        _write_csv(
            out_dir / "orders" / f"dt={day.isoformat()}" / "part-00000.csv",
            ORDER_FIELDS,
            order_rows,
        )

        partitions.append(
            {
                "date": day.isoformat(),
                "events_raw_rows": len(event_lines),
                "orders_raw_rows": len(order_rows),
            }
        )

    manifest: dict[str, Any] = {
        "schema_version": 1,
        "generator": "datapulse.generate",
        "generated_at": datetime.now(_CN_TZ).isoformat(timespec="seconds"),
        "seed": config.seed,
        "start_date": start_date.isoformat(),
        "end_date": config.end_date.isoformat(),
        "days": config.days,
        "parameters": {
            "sessions_per_day": config.sessions_per_day,
            "users": config.users,
            "products": config.products,
            "duplicate_rate": config.duplicate_rate,
            "late_rate": config.late_rate,
            "bad_rate": config.bad_rate,
        },
        "dimensions": {"users": len(users), "products": len(products)},
        "events": {
            "valid_events": total_valid_events,
            "late_events": total_late_events,
            "duplicate_rows": total_event_duplicates,
            "bad_rows": event_bad_counts,
            "total_bad_rows": total_event_bad,
            "total_raw_rows": (
                total_valid_events + total_event_duplicates + total_event_bad
            ),
            "partitions": len(partitions),
        },
        "orders": {
            "clean_rows": total_order_clean,
            "paid_rows": total_order_paid,
            "cancelled_rows": total_order_cancelled,
            "duplicate_rows": total_order_duplicates,
            "bad_rows": order_bad_counts,
            "total_bad_rows": total_order_bad,
            "total_raw_rows": (
                total_order_clean + total_order_duplicates + total_order_bad
            ),
            "partitions": len(partitions),
        },
        "partitions": partitions,
    }
    _write_manifest(out_dir, manifest)
    return manifest


__all__ = [
    "BAD_EVENT_TYPES",
    "BAD_ORDER_TYPES",
    "EVENT_FIELDS",
    "GeneratorConfig",
    "ORDER_FIELDS",
    "PRODUCT_FIELDS",
    "USER_FIELDS",
    "generate_dataset",
]
