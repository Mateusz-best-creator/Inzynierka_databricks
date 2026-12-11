"""Entry point for generating and exporting synthetic e-commerce datasets.

Orchestrator generetaing data across user, product, order, behavioral, and
payment domains, optionally injects controlled data quality anomalies, and
writes all tables to JSON, Parquet, CSV, and Excel formats.
"""

import os

import config
from export import (
    write_csv_file,
    write_excel_file,
    write_json_file,
    write_parquet_file,
)
from generators.behavioral import generate_sessions_and_clickstreams
from generators.orders import generate_orders_data
from generators.payments import generate_payments_domain_tables
from generators.products import (
    generate_categories_table,
    generate_products_domain_tables,
)
from generators.users import generate_users_data
from errors import inject_incorrect_data


def main() -> None:
    """Executes the end-to-end synthetic e-commerce data generation pipeline.
    Also handles optional error injection and multi-format exports to disk.
    """
    os.makedirs(config.OUTPUT_DIRECTORY, exist_ok=True)

    # 1. Foundation Domains
    users, profiles, contacts, locations_history, locations, status_history = (
        generate_users_data()
    )
    categories, category_mapping = generate_categories_table()
    products_catalog, product_inventory, product_pricing = (
        generate_products_domain_tables(config.NUMBER_OF_PRODUCTS, category_mapping)
    )

    # 2. Orders & Purchase Metadata
    (
        _,
        order_details,
        order_history,
        order_items,
        order_item_price,
        order_payment_info,
        order_purchase_meta,
    ) = generate_orders_data(
        users,
        products_catalog,
        product_pricing,
        product_inventory,
        locations_history,
        locations,
        status_history,
    )

    # 3. Web Sessions & Clickstreams
    order_table, sessions, clickstream = generate_sessions_and_clickstreams(
        users, products_catalog, order_purchase_meta
    )

    # 4. Payments & Audit Logs
    payment_details, payment_history = generate_payments_domain_tables(
        order_payment_info
    )

    # 5. Error Injection Toggle
    if config.INJECT_ERRORS:
        inject_incorrect_data(
            order_table,
            order_items,
            order_item_price,
            order_history,
            categories,
            products_catalog,
            product_inventory,
            product_pricing,
            payment_details,
            payment_history,
            contacts,
        )

    # 6. Multi-Format Exports
    json_tables = {
        "categories_table.json": categories,
        "product_catalog_table.json": products_catalog,
        "product_inventory_table.json": product_inventory,
        "product_pricing_history_table.json": product_pricing,
    }

    parquet_tables = {
        "session.parquet": sessions,
        "event_clickstream.parquet": clickstream,
    }

    csv_tables = {
        "users_table.csv": users,
        "user_profile_table.csv": profiles,
        "user_contact_table.csv": contacts,
        "user_location_table.csv": locations_history,
        "location_table.csv": locations,
        "user_status_history_table.csv": status_history,
        "payment_details_table.csv": payment_details,
        "payment_status_history_table.csv": payment_history,
    }

    excel_tables = {
        "orders_table.xlsx": order_table,
        "order_details_table.xlsx": order_details,
        "order_status_history_table.xlsx": order_history,
        "order_items_table.xlsx": order_items,
        "order_item_pricing_table.xlsx": order_item_price,
    }

    for filename, rows in json_tables.items():
        write_json_file(os.path.join(config.OUTPUT_DIRECTORY, filename), rows)
        print(f"[JSON] [{filename}]: {len(rows)} rows generated.")

    for filename, rows in parquet_tables.items():
        write_parquet_file(os.path.join(config.OUTPUT_DIRECTORY, filename), rows)
        print(f"[PARQUET] [{filename}]: {len(rows)} rows generated.")

    for filename, rows in csv_tables.items():
        write_csv_file(os.path.join(config.OUTPUT_DIRECTORY, filename), rows)
        print(f"[CSV] [{filename}]: {len(rows)} rows generated.")

    for filename, rows in excel_tables.items():
        write_excel_file(os.path.join(config.OUTPUT_DIRECTORY, filename), rows)
        print(f"[EXCEL] [{filename}]: {len(rows)} rows generated.")


if __name__ == "__main__":
    main()
