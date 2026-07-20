"""Continuous CRUD traffic for the inventory schema."""
import os
import random
import string
import sys
import time

import psycopg

DSN = os.environ.get(
    "DATAGEN_DSN", "postgresql://postgres:postgres@postgres-source:5432/postgres"
)
INTERVAL = float(os.environ.get("DATAGEN_INTERVAL_SECONDS", "2"))


def rand_str(n=8):
    return "".join(random.choices(string.ascii_lowercase, k=n))


def insert_customer(cur):
    cur.execute(
        "INSERT INTO inventory.customers (first_name, last_name, email) VALUES (%s, %s, %s)",
        (rand_str().title(), rand_str().title(), f"{rand_str(12)}@example.com"),
    )


def update_customer(cur):
    cur.execute(
        "UPDATE inventory.customers SET email = %s WHERE id = "
        "(SELECT id FROM inventory.customers ORDER BY random() LIMIT 1)",
        (f"{rand_str(12)}@example.com",),
    )


def delete_customer(cur):
    # only generated customers never referenced by orders — keeps FK intact
    cur.execute(
        "DELETE FROM inventory.customers WHERE id = ("
        " SELECT id FROM inventory.customers"
        " WHERE id > 1004 AND id NOT IN (SELECT purchaser FROM inventory.orders)"
        " ORDER BY random() LIMIT 1)"
    )


def insert_order(cur):
    cur.execute(
        "INSERT INTO inventory.orders (order_date, purchaser, quantity, product_id) "
        "VALUES (CURRENT_DATE, %s, %s, %s)",
        (random.randint(1001, 1004), random.randint(1, 5), random.randint(101, 109)),
    )


def update_product(cur):
    # keeps the products table's iceberg snapshots advancing so its
    # freshness DQ check stays meaningful
    cur.execute(
        "UPDATE inventory.products SET weight = round((random() * 10 + 0.1)::numeric, 2) "
        "WHERE id = %s",
        (random.randint(101, 109),),
    )


def update_stock(cur):
    cur.execute(
        "UPDATE inventory.products_on_hand SET quantity = %s WHERE product_id = %s",
        (random.randint(0, 100), random.randint(101, 109)),
    )


OPS = [
    (insert_customer, 4),
    (update_customer, 3),
    (delete_customer, 1),
    (insert_order, 1),
    (update_stock, 1),
    (update_product, 1),
]
POOL = [op for op, weight in OPS for _ in range(weight)]


def main():
    once = "--once" in sys.argv
    while True:
        try:
            with psycopg.connect(DSN) as conn:
                while True:
                    with conn.cursor() as cur:
                        random.choice(POOL)(cur)
                    conn.commit()
                    if once:
                        return
                    time.sleep(INTERVAL)
        except psycopg.OperationalError as exc:
            print(f"db unavailable, retrying in 5s: {exc}", flush=True)
            if once:
                raise
            time.sleep(5)


if __name__ == "__main__":
    main()
