#!/usr/bin/env python3
"""Prepare REES46 eCommerce Behavior dataset with deterministic `event_id`.

Supports two modes:
  1. Transform an existing Kaggle REES46 CSV file (`--input`) by prepending `event_id`.
  2. Generate a realistic sample CSV (`--generate-sample`) matching REES46 schema,
     category/brand/price structure, and ~95% view / ~3% cart / ~2% purchase mix.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

OUTPUT_FIELDS = [
    "event_id",
    "event_time",
    "event_type",
    "product_id",
    "category_id",
    "category_code",
    "brand",
    "price",
    "user_id",
    "user_session",
]

CATEGORIES = [
    {
        "category_code": "electronics.smartphone",
        "category_id": "2053013555631882655",
        "brands": ["apple", "samsung", "xiaomi", "huawei"],
        "price_range": (180.0, 1299.0),
        "weight": 0.36,
    },
    {
        "category_code": "computers.notebook",
        "category_id": "2053013558920217191",
        "brands": ["lenovo", "asus", "hp", "acer", "apple"],
        "price_range": (390.0, 1890.0),
        "weight": 0.18,
    },
    {
        "category_code": "appliances.kitchen.washer",
        "category_id": "2053013563810775923",
        "brands": ["lg", "bosch", "samsung", "beko"],
        "price_range": (240.0, 890.0),
        "weight": 0.16,
    },
    {
        "category_code": "apparel.shoes",
        "category_id": "2053013565480109001",
        "brands": ["nike", "adidas", "puma", "rieker"],
        "price_range": (35.0, 220.0),
        "weight": 0.18,
    },
    {
        "category_code": "furniture.living_room.sofa",
        "category_id": "2053013566142809077",
        "brands": ["ikea", "askona", "hoff"],
        "price_range": (210.0, 1150.0),
        "weight": 0.12,
    },
]


def make_event_id(row_idx: int, raw_key: str) -> str:
    """Return a deterministic, human-readable event_id (`ev_000042_8b1c9e`)."""
    digest = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()[:6]
    return f"ev_{row_idx:06d}_{digest}"


def normalize_category(raw_cat: str | None) -> str:
    val = (raw_cat or "").strip()
    return val if val else "uncategorized"


def process_kaggle_csv(
    input_path: Path,
    output_path: Path,
    limit: int | None,
    only_known_categories: bool,
) -> dict[str, int]:
    """Read a Kaggle REES46 CSV and write a copy with `event_id` prepended."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    counts = {"total": 0, "view": 0, "cart": 0, "purchase": 0}
    seen_ids: set[str] = set()

    with (
        input_path.open("r", encoding="utf-8", newline="") as src,
        output_path.open("w", encoding="utf-8", newline="") as dst,
    ):
        reader = csv.DictReader(src)
        writer = csv.DictWriter(dst, fieldnames=OUTPUT_FIELDS)
        writer.writeheader()

        for raw_idx, row in enumerate(reader, start=1):
            event_type = (row.get("event_type") or "").strip().lower()
            if event_type not in ("view", "cart", "purchase"):
                continue

            cat_code = normalize_category(row.get("category_code"))
            if only_known_categories and cat_code == "uncategorized":
                continue

            try:
                price_val = round(float(row.get("price") or 0.0), 2)
            except ValueError:
                continue
            if price_val < 0:
                continue

            counts["total"] += 1
            row_idx = counts["total"]
            raw_key = "|".join(
                [
                    str(raw_idx),
                    (row.get("event_time") or "").strip(),
                    event_type,
                    (row.get("product_id") or "").strip(),
                    (row.get("user_id") or "").strip(),
                    (row.get("user_session") or "").strip(),
                ]
            )
            ev_id = make_event_id(row_idx, raw_key)
            while ev_id in seen_ids:
                ev_id = make_event_id(row_idx, f"{raw_key}|dup")
            seen_ids.add(ev_id)

            writer.writerow(
                {
                    "event_id": ev_id,
                    "event_time": (row.get("event_time") or "").strip(),
                    "event_type": event_type,
                    "product_id": (row.get("product_id") or "").strip(),
                    "category_id": (row.get("category_id") or "").strip(),
                    "category_code": cat_code,
                    "brand": (row.get("brand") or "").strip() or "generic",
                    "price": f"{price_val:.2f}",
                    "user_id": (row.get("user_id") or "").strip(),
                    "user_session": (row.get("user_session") or "").strip(),
                }
            )
            counts[event_type] += 1

            if limit is not None and counts["total"] >= limit:
                break

    return counts


def generate_sample_csv(output_path: Path, rows: int, seed: int = 20261208) -> dict[str, int]:
    """Generate a deterministic sample CSV following REES46 schema and event ratios."""
    rng = random.Random(seed)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    cat_weights = [c["weight"] for c in CATEGORIES]
    # Build deterministic product catalog per category
    catalog: list[tuple[dict, int, str, float]] = []
    for cat_idx, cat in enumerate(CATEGORIES):
        lo, hi = cat["price_range"]
        for item_idx in range(40):
            product_id = 1000000 + cat_idx * 1000 + item_idx
            brand = cat["brands"][item_idx % len(cat["brands"])]
            price = round(rng.uniform(lo, hi), 2)
            catalog.append((cat, product_id, brand, price))

    catalog_by_cat = {
        c["category_code"]: [item for item in catalog if item[0]["category_code"] == c["category_code"]]
        for c in CATEGORIES
    }

    base_ts = datetime(2019, 10, 14, 12, 0, 0, tzinfo=timezone.utc)
    counts = {"total": 0, "view": 0, "cart": 0, "purchase": 0}

    with output_path.open("w", encoding="utf-8", newline="") as dst:
        writer = csv.DictWriter(dst, fieldnames=OUTPUT_FIELDS)
        writer.writeheader()

        for row_idx in range(1, rows + 1):
            # Advance 25-60ms per event on average so 60k events span ~40 minutes of realistic REES46 time
            event_ts = base_ts + timedelta(milliseconds=row_idx * 42 + rng.randint(0, 35))
            event_time_str = event_ts.strftime("%Y-%m-%d %H:%M:%S UTC")

            # ~95% view, ~3% cart, ~2% purchase
            roll = rng.random()
            if roll < 0.95:
                event_type = "view"
            elif roll < 0.98:
                event_type = "cart"
            else:
                event_type = "purchase"

            chosen_cat = rng.choices(CATEGORIES, weights=cat_weights, k=1)[0]
            _, product_id, brand, price = rng.choice(catalog_by_cat[chosen_cat["category_code"]])

            user_id = 512000000 + rng.randint(1, 18000)
            session_seed = f"{user_id}-{row_idx // 6}"
            session_hash = hashlib.md5(session_seed.encode("utf-8")).hexdigest()
            user_session = (
                f"{session_hash[0:8]}-{session_hash[8:12]}-{session_hash[12:16]}-"
                f"{session_hash[16:20]}-{session_hash[20:32]}"
            )

            raw_key = f"{row_idx}|{event_time_str}|{event_type}|{product_id}|{user_id}|{user_session}"
            ev_id = make_event_id(row_idx, raw_key)

            writer.writerow(
                {
                    "event_id": ev_id,
                    "event_time": event_time_str,
                    "event_type": event_type,
                    "product_id": str(product_id),
                    "category_id": chosen_cat["category_id"],
                    "category_code": chosen_cat["category_code"],
                    "brand": brand,
                    "price": f"{price:.2f}",
                    "user_id": str(user_id),
                    "user_session": user_session,
                }
            )
            counts["total"] += 1
            counts[event_type] += 1

    return counts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Prepare REES46 dataset with deterministic event_id")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--input", type=Path, help="Path to original Kaggle REES46 CSV")
    group.add_argument(
        "--generate-sample",
        action="store_true",
        help="Generate synthetic sample matching REES46 schema and event ratios",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("demo/data/rees46_sample_with_id.csv"),
        help="Output CSV path",
    )
    parser.add_argument("--limit", type=int, default=60000, help="Max rows when reading --input")
    parser.add_argument("--rows", type=int, default=60000, help="Rows to generate with --generate-sample")
    parser.add_argument(
        "--keep-uncategorized",
        action="store_true",
        help="Keep rows missing category_code when reading --input",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.generate_sample:
        stats = generate_sample_csv(args.output, rows=args.rows)
        mode_label = "generated sample"
    else:
        stats = process_kaggle_csv(
            input_path=args.input,
            output_path=args.output,
            limit=args.limit,
            only_known_categories=not args.keep_uncategorized,
        )
        mode_label = f"transformed {args.input}"

    total = max(stats["total"], 1)
    print(
        f"[prepare_data] ({mode_label}) -> {args.output} | "
        f"total={stats['total']} | "
        f"view={stats['view']} ({stats['view'] / total:.2%}) | "
        f"cart={stats['cart']} ({stats['cart'] / total:.2%}) | "
        f"purchase={stats['purchase']} ({stats['purchase'] / total:.2%})"
    )


if __name__ == "__main__":
    main()
