"""Small synthetic contracts, not a specification of Westwing's actual API."""

import hashlib
import json
import math
from datetime import datetime


def canonical(value):
    """Object order is irrelevant; array order and null/missing are significant."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False).encode("utf-8")


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def timestamp(value):
    if not isinstance(value, str):
        raise ValueError("timestamp must be an ISO-8601 string")
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise ValueError("invalid ISO-8601 timestamp") from None
    if result.tzinfo is None:
        raise ValueError("timestamp must include a timezone")
    return result


def text(value):
    return isinstance(value, str) and bool(value.strip())


def validate_product(product):
    if not isinstance(product, dict):
        raise ValueError("product must be an object")
    for field in ("sku", "name", "category", "status", "currency"):
        if not text(product.get(field)):
            raise ValueError(f"missing/invalid product {field}")
    price = product.get("price")
    if type(price) not in (int, float) or not math.isfinite(price) or price < 0:
        raise ValueError("price must be a finite nonnegative number")
    timestamp(product.get("updated_at"))
    attributes = product.get("attributes")
    if not isinstance(attributes, dict) or not all(text(k) for k in attributes):
        raise ValueError("attributes must be an object with nonempty names")
    canonical(product)  # Reject non-JSON values, including NaN in unknown fields.


def product_hash(product):
    # Only these reserved, top-level extraction fields are non-business metadata.
    # Do NOT strip attributes with the same names or source updated_at.
    return digest({k: v for k, v in product.items()
                   if k not in {"_loaded_at", "_extracted_at"}})


def validate_snapshot(snapshot):
    if not isinstance(snapshot, dict):
        raise ValueError("snapshot must be an object")
    for field in ("source", "scope", "snapshot_id"):
        if not text(snapshot.get(field)):
            raise ValueError(f"missing snapshot {field}")
    timestamp(snapshot.get("observed_at"))
    # Fixture proof only: a real adapter must establish consistency/completeness.
    if snapshot.get("complete") is not True:
        raise ValueError("snapshot completeness is not verified")
    pagination = snapshot.get("pagination", {})
    if not isinstance(pagination, dict):
        raise ValueError("pagination must be an object")
    pages = pagination.get("pages_read")
    expected = pagination.get("expected_pages")
    if (type(pages) is not int or pages < 1 or type(expected) is not int
            or pages != expected or "next_cursor" not in pagination
            or pagination["next_cursor"] is not None):
        raise ValueError("incomplete pagination")
    products = snapshot.get("products")
    if not isinstance(products, list):
        raise ValueError("products must be a list")
    count = snapshot.get("expected_count")
    if "expected_count" in snapshot and (type(count) is not int or count != len(products)):
        raise ValueError("snapshot count mismatch")
    indexed = {}
    for product in products:
        validate_product(product)
        if product["sku"] in indexed:
            raise ValueError("duplicate SKU")
        indexed[product["sku"]] = product
    return indexed


def change_envelope(*, source, scope, run_id, event_id, sku, operation,
                    payload_mode, observed_at, source_version=None, cursor=None,
                    source_effective_at=None, before=None, after=None, patch=None):
    """Common envelope for derived snapshot events and synthetic source events."""
    for value in (source, scope, run_id, event_id, sku):
        if not text(value):
            raise ValueError("event identifiers must be nonempty strings")
    if operation not in {"INSERT", "UPDATE", "DELETE"}:
        raise ValueError("invalid operation")
    if payload_mode not in {"full", "patch"}:
        raise ValueError("invalid payload mode")
    timestamp(observed_at)
    if source_effective_at is not None:
        timestamp(source_effective_at)
    return dict(source=source, scope=scope, run_id=run_id, event_id=event_id,
                sku=sku, operation=operation, payload_mode=payload_mode,
                source_version=source_version, cursor=cursor,
                source_effective_at=source_effective_at, observed_at=observed_at,
                before=before, after=after, patch=patch)
