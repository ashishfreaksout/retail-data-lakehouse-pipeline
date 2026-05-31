"""Generate small demo retail CSV files for local pipeline testing.

The generated files are synthetic demo data only. They do not represent
real customers, real orders, or real business performance.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
import random

import pandas as pd


OUTPUT_DIR = Path(__file__).resolve().parent
RANDOM_SEED = 42


def build_customers() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "customer_id": 1,
                "customer_name": "Demo Customer 001",
                "email": "customer001@example.com",
                "state": "CA",
                "created_at": "2025-01-03",
            },
            {
                "customer_id": 2,
                "customer_name": "Demo Customer 002",
                "email": "customer002@example.com",
                "state": "WA",
                "created_at": "2025-01-08",
            },
            {
                "customer_id": 3,
                "customer_name": "Demo Customer 003",
                "email": "customer003@example.com",
                "state": "OR",
                "created_at": "2025-01-15",
            },
            {
                "customer_id": 4,
                "customer_name": "Demo Customer 004",
                "email": "customer004@example.com",
                "state": "NV",
                "created_at": "2025-01-21",
            },
            {
                "customer_id": 5,
                "customer_name": "Demo Customer 005",
                "email": "customer005@example.com",
                "state": "AZ",
                "created_at": "2025-02-01",
            },
            {
                "customer_id": 6,
                "customer_name": "Demo Customer 006",
                "email": "customer006@example.com",
                "state": "CA",
                "created_at": "2025-02-10",
            },
            {
                "customer_id": 7,
                "customer_name": "Demo Customer 007",
                "email": "customer007@example.com",
                "state": "TX",
                "created_at": "2025-02-18",
            },
            {
                "customer_id": 8,
                "customer_name": "Demo Customer 008",
                "email": "customer008@example.com",
                "state": "CO",
                "created_at": "2025-02-25",
            },
        ]
    )


def build_products() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "product_id": 101,
                "product_name": "Demo Wireless Mouse",
                "category": "Electronics",
                "unit_price": 24.99,
            },
            {
                "product_id": 102,
                "product_name": "Demo Mechanical Keyboard",
                "category": "Electronics",
                "unit_price": 89.99,
            },
            {
                "product_id": 103,
                "product_name": "Demo Water Bottle",
                "category": "Home",
                "unit_price": 18.50,
            },
            {
                "product_id": 104,
                "product_name": "Demo Running Socks",
                "category": "Apparel",
                "unit_price": 12.00,
            },
            {
                "product_id": 105,
                "product_name": "Demo Desk Lamp",
                "category": "Home",
                "unit_price": 39.95,
            },
            {
                "product_id": 106,
                "product_name": "Demo Travel Backpack",
                "category": "Travel",
                "unit_price": 64.75,
            },
        ]
    )


def build_orders(customers: pd.DataFrame) -> pd.DataFrame:
    random.seed(RANDOM_SEED)
    start_date = date(2025, 3, 1)
    statuses = ["completed", "completed", "completed", "shipped", "cancelled"]

    rows = []
    for order_id in range(1001, 1021):
        customer_id = int(random.choice(customers["customer_id"].tolist()))
        order_date = start_date + timedelta(days=random.randint(0, 13))
        rows.append(
            {
                "order_id": order_id,
                "customer_id": customer_id,
                "order_date": order_date.isoformat(),
                "order_status": random.choice(statuses),
            }
        )

    return pd.DataFrame(rows)


def build_order_items(orders: pd.DataFrame, products: pd.DataFrame) -> pd.DataFrame:
    random.seed(RANDOM_SEED)
    product_lookup = {
        int(row.product_id): float(row.unit_price)
        for row in products.itertuples(index=False)
    }
    product_ids = list(product_lookup.keys())

    rows = []
    order_item_id = 5001
    for order in orders.itertuples(index=False):
        item_count = random.randint(1, 3)
        chosen_products = random.sample(product_ids, item_count)
        for product_id in chosen_products:
            rows.append(
                {
                    "order_item_id": order_item_id,
                    "order_id": int(order.order_id),
                    "product_id": product_id,
                    "quantity": random.randint(1, 4),
                    "unit_price": product_lookup[product_id],
                }
            )
            order_item_id += 1

    return pd.DataFrame(rows)


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    customers = build_customers()
    products = build_products()
    orders = build_orders(customers)
    order_items = build_order_items(orders, products)

    datasets = {
        "customers.csv": customers,
        "products.csv": products,
        "orders.csv": orders,
        "order_items.csv": order_items,
    }

    for filename, dataframe in datasets.items():
        output_path = OUTPUT_DIR / filename
        dataframe.to_csv(output_path, index=False)
        print(f"Wrote {len(dataframe):>3} demo rows to {output_path}")

    print("\nGenerated synthetic demo retail data only. Do not treat it as real business data.")


if __name__ == "__main__":
    main()
