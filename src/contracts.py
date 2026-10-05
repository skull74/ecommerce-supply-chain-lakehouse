from dataclasses import dataclass


@dataclass(frozen=True)
class Table:
    filename: str
    types: dict[str, str]
    key: tuple[str, ...]
    required: tuple[str, ...] = ()
    references: tuple[tuple[str, str], ...] = ()
    nonnegative: tuple[str, ...] = ()


TABLES = {
    "customers": Table(
        "olist_customers_dataset.csv",
        {"customer_id": "string", "customer_unique_id": "string", "customer_state": "string"},
        ("customer_id",),
        ("customer_unique_id", "customer_state"),
    ),
    "products": Table(
        "olist_products_dataset.csv",
        {"product_id": "string", "product_category_name": "string"},
        ("product_id",),
    ),
    "sellers": Table(
        "olist_sellers_dataset.csv",
        {"seller_id": "string", "seller_state": "string"},
        ("seller_id",),
        ("seller_state",),
    ),
    "orders": Table(
        "olist_orders_dataset.csv",
        {
            "order_id": "string",
            "customer_id": "string",
            "order_status": "string",
            "order_purchase_timestamp": "timestamp",
            "order_delivered_customer_date": "timestamp",
            "order_estimated_delivery_date": "timestamp",
        },
        ("order_id",),
        ("customer_id", "order_status", "order_purchase_timestamp"),
        (("customer_id", "customers"),),
    ),
    "order_items": Table(
        "olist_order_items_dataset.csv",
        {
            "order_id": "string",
            "order_item_id": "int",
            "product_id": "string",
            "seller_id": "string",
            "price": "decimal(18,2)",
            "freight_value": "decimal(18,2)",
        },
        ("order_id", "order_item_id"),
        ("product_id", "seller_id", "price", "freight_value"),
        (("order_id", "orders"), ("product_id", "products"), ("seller_id", "sellers")),
        ("price", "freight_value"),
    ),
    "order_payments": Table(
        "olist_order_payments_dataset.csv",
        {
            "order_id": "string",
            "payment_sequential": "int",
            "payment_type": "string",
            "payment_value": "decimal(18,2)",
        },
        ("order_id", "payment_sequential"),
        ("payment_type", "payment_value"),
        (("order_id", "orders"),),
        ("payment_value",),
    ),
}

OPTIONAL_BRONZE = {
    "reviews": "olist_order_reviews_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}
