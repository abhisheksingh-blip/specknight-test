"""Landing volume writer: field allowlists, staging writes and atomic promotion.

Layout under ``/Volumes/<catalog>/<raw_schema>/landing``::

    _staging/<run_id>/{original,normalized}/<dataset>/...   never read by the pipeline
    original/<dataset>/run_id=<run_id>/...                   files as received, buyer PII redacted
    normalized/<dataset>/run_id=<run_id>/*.jsonl             allowlisted rows + lineage
    _promoted/<run_id>                                       marker written after promotion
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
from typing import Any, Iterable

logger = logging.getLogger(__name__)

# Columns each dataset may carry into the workspace. Anything else (BuyerInfo, buyer-*,
# recipient names, street address lines, phone numbers) is dropped before writing (AC-9).
ALLOWLISTS: dict[str, tuple[str, ...]] = {
    "order_lines": (
        "amazon_order_id", "order_item_id", "purchase_date", "last_update_date", "order_status",
        "fulfillment_channel", "sales_channel", "marketplace_id", "is_business_order",
        "ship_city", "ship_state", "ship_postal_code", "ship_country",
        "asin", "seller_sku", "title", "quantity_ordered", "quantity_shipped", "currency_code",
        "item_price", "item_tax", "shipping_price", "shipping_tax", "shipping_discount", "promotion_discount",
    ),
    "returns_fba": (
        "return_date", "amazon_order_id", "seller_sku", "asin", "fnsku", "product_name", "quantity",
        "fulfillment_center_id", "detailed_disposition", "reason", "status", "license_plate_number",
        "customer_comments",
    ),
    "returns_mfn": (
        "amazon_order_id", "order_date", "return_date", "return_status", "amazon_rma_id", "seller_rma_id",
        "currency_code", "asin", "seller_sku", "item_name", "quantity", "return_reason", "return_type",
        "resolution", "refunded_amount",
    ),
    "settlement": (
        "settlement_id", "settlement_start_date", "settlement_end_date", "deposit_date", "total_amount",
        "currency_code", "transaction_type", "amazon_order_id", "adjustment_id", "shipment_id",
        "marketplace_name", "amount_type", "amount_description", "amount", "fulfillment_id",
        "posted_date", "posted_date_time", "order_item_code", "seller_sku", "quantity_purchased",
    ),
    "listings": (
        "item_name", "listing_id", "seller_sku", "price", "quantity", "open_date", "asin",
        "product_id", "product_id_type", "fulfillment_channel", "listing_status",
    ),
    "catalog_items": ("asin", "marketplace_id", "brand", "item_name", "category"),
}

# Report header (after snake_case) -> curated column name.
RENAMES: dict[str, dict[str, str]] = {
    "returns_fba": {"order_id": "amazon_order_id", "sku": "seller_sku"},
    "returns_mfn": {
        "order_id": "amazon_order_id",
        "merchant_sku": "seller_sku",
        "return_request_date": "return_date",
        "return_request_status": "return_status",
        "return_quantity": "quantity",
    },
    "settlement": {"currency": "currency_code", "order_id": "amazon_order_id", "sku": "seller_sku"},
    "listings": {"asin1": "asin", "status": "listing_status"},
}

# Source fields (after flattening, snake_case and renames) we know about and deliberately
# drop. Anything that is neither allowlisted, listed here nor buyer PII is schema drift (AC-7).
KNOWN_IGNORED: dict[str, frozenset[str]] = {
    "returns_mfn": frozenset({
        "label_type", "label_cost", "return_carrier", "tracking_id", "label_to_be_paid_by", "a_to_z_claim",
        "is_prime", "in_policy", "invoice_number", "return_delivery_date", "order_amount", "order_quantity",
        "safe_t_action_reason", "safe_t_claim_id", "safe_t_claim_state", "safe_t_claim_creation_time",
        "safe_t_claim_reimbursement_amount", "category",
    }),
    "settlement": frozenset({"merchant_order_id", "merchant_order_item_id", "merchant_adjustment_item_id",
                             "promotion_id"}),
    "listings": frozenset({
        "item_description", "image_url", "item_is_marketplace", "zshop_shipping_fee", "item_note", "item_condition",
        "zshop_category1", "zshop_browse_path", "zshop_storefront_feature", "asin2", "asin3",
        "will_ship_internationally", "expedited_shipping", "zshop_boldface", "bid_for_featured_placement",
        "add_delete", "pending_quantity", "merchant_shipping_group",
    }),
}

LINEAGE_FIELDS = (
    "_line_number", "_extract_run_id", "_report_id", "_report_type", "_seller_account",
    "_marketplace_id", "_data_start", "_data_end", "_original_file",
)

_FORBIDDEN = re.compile(r"(^buyer|^recipient|email|phone|address_line|^ship_address_[123]$|^ship_name$)")

# Values redacted from original files before they are written: buyer identifiers plus the
# quasi-identifiers that are only kept (masked, purged after retention) in the tables.
_REDACT = re.compile(
    r"(^buyer|^recipient|^bill_|email|phone|address_line|^ship_address|^ship_name$|^name$|postal_code|"
    r"customer_comments)"
)
REDACTED = "[REDACTED]"

for _ds, _cols in ALLOWLISTS.items():
    for _c in _cols:
        assert not _FORBIDDEN.search(_c), f"PII column {_c} must not be allowlisted for {_ds}"


def snake_case(name: str) -> str:
    """``AmazonOrderId`` / ``amazon-order-id`` / ``Order ID`` -> ``amazon_order_id`` style."""
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name.strip())
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", s)
    s = re.sub(r"[^0-9A-Za-z]+", "_", s)
    return s.strip("_").lower()


def _flatten(record: dict, prefix: str = "") -> Iterable[tuple[str, Any]]:
    for key, value in record.items():
        name = f"{prefix}_{snake_case(key)}" if prefix else snake_case(key)
        if isinstance(value, dict):
            yield from _flatten(value, name)
        else:
            yield name, value


def _as_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, dict)):
        return json.dumps(value, sort_keys=True)
    return str(value)


def allowlist_fields(dataset: str, record: dict) -> dict[str, str | None]:
    """Flatten, rename and keep only allowlisted fields; every value becomes text or None."""
    allowed = set(ALLOWLISTS[dataset])
    renames = RENAMES.get(dataset, {})
    out: dict[str, str | None] = {}
    for name, value in _flatten(record):
        if name.startswith("_"):
            continue
        name = renames.get(name, name)
        if name in allowed:
            out[name] = _as_text(value)
    return out


def unexpected_fields(dataset: str, records: Iterable[dict]) -> list[str]:
    """Source fields that are not allowlisted, known-ignored or buyer PII (schema drift)."""
    known = set(ALLOWLISTS[dataset]) | KNOWN_IGNORED.get(dataset, frozenset())
    renames = RENAMES.get(dataset, {})
    found: set[str] = set()
    for record in records:
        source = {k: v for k, v in record.items() if not k.startswith("_")}  # lineage, e.g. _line_number
        for name, _ in _flatten(source):
            name = renames.get(name, name)
            if name not in known and not _FORBIDDEN.search(name):
                found.add(name)
    return sorted(found)


def _redact_json(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            k: REDACTED if v not in (None, "") and _REDACT.search(snake_case(k)) else _redact_json(v)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [_redact_json(v) for v in value]
    return value


def _redact_tsv(data: bytes) -> bytes:
    try:
        text, encoding = data.decode("utf-8"), "utf-8"
    except UnicodeDecodeError:
        text, encoding = data.decode("cp1252"), "cp1252"
    lines = text.split("\n")
    header = [snake_case(h) for h in lines[0].rstrip("\r").lstrip("\ufeff").split("\t")]
    pii = {i for i, h in enumerate(header) if _REDACT.search(h)}
    if not pii:
        return data
    out = [lines[0]]
    for line in lines[1:]:
        body = line[:-1] if line.endswith("\r") else line
        cells = [REDACTED if i in pii and c.strip() else c for i, c in enumerate(body.split("\t"))]
        out.append("\t".join(cells) + line[len(body):])
    return "\n".join(out).encode(encoding)


def redact_original(name: str, data: bytes) -> bytes:
    """Replace buyer PII values in an original JSON or TSV document; other bytes are kept."""
    if name.endswith(".json"):
        doc = json.loads(data)
        redacted = _redact_json(doc)
        return data if redacted == doc else json.dumps(redacted, sort_keys=True).encode()
    if name.endswith((".tsv", ".txt")):
        return _redact_tsv(data)
    return data


class LandingWriter:
    def __init__(self, landing_root: str, run_id: str):
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", run_id):
            raise ValueError(f"Invalid run_id {run_id!r}")
        self.root = landing_root.rstrip("/")
        self.run_id = run_id
        self.staging = os.path.join(self.root, "_staging", run_id)

    def final_path(self, kind: str, dataset: str, name: str) -> str:
        return os.path.join(self.root, kind, dataset, f"run_id={self.run_id}", name)

    def _staged_path(self, kind: str, dataset: str, name: str) -> str:
        path = os.path.join(self.staging, kind, dataset, name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        return path

    def write_original(self, dataset: str, name: str, data: bytes) -> str:
        """Store the document as received with buyer PII redacted; returns its path after promotion."""
        with open(self._staged_path("original", dataset, name), "wb") as fh:
            fh.write(redact_original(name, data))
        return self.final_path("original", dataset, name)

    def write_normalized(self, dataset: str, name: str, rows: Iterable[dict], lineage: dict) -> tuple[str, int]:
        """Write allowlisted JSONL rows with lineage columns; returns (final path, row count)."""
        unknown = set(lineage) - set(LINEAGE_FIELDS)
        if unknown:
            raise ValueError(f"Unknown lineage fields {sorted(unknown)}")
        count = 0
        with open(self._staged_path("normalized", dataset, name), "w", encoding="utf-8") as fh:
            for index, row in enumerate(rows, start=1):
                out: dict[str, Any] = allowlist_fields(dataset, row)
                out.update({k: _as_text(v) for k, v in lineage.items()})
                out["_line_number"] = int(row.get("_line_number") or index)
                fh.write(json.dumps(out, sort_keys=True) + "\n")
                count += 1
        return self.final_path("normalized", dataset, name), count

    def promote(self) -> list[str]:
        """Move this run's staged files to their final folders, one directory per dataset.

        Rerunning after a successful promotion is a no-op; rerunning after a partial one
        finishes the remaining datasets.
        """
        marker = os.path.join(self.root, "_promoted", self.run_id)
        if os.path.exists(marker):
            logger.info("Run %s already promoted", self.run_id)
            return []
        promoted: list[str] = []
        # Originals first, so a normalized row never points at a missing original file.
        for kind in ("original", "normalized"):
            kind_dir = os.path.join(self.staging, kind)
            if not os.path.isdir(kind_dir):
                continue
            for dataset in sorted(os.listdir(kind_dir)):
                src = os.path.join(kind_dir, dataset)
                dest = os.path.join(self.root, kind, dataset, f"run_id={self.run_id}")
                os.makedirs(os.path.dirname(dest), exist_ok=True)
                if os.path.exists(dest):
                    for name in os.listdir(src):
                        os.replace(os.path.join(src, name), os.path.join(dest, name))
                    os.rmdir(src)
                else:
                    os.rename(src, dest)
                promoted.append(dest)
        if os.path.isdir(self.staging):
            shutil.rmtree(self.staging)
        os.makedirs(os.path.dirname(marker), exist_ok=True)
        with open(marker, "w", encoding="utf-8") as fh:
            fh.write("\n".join(promoted) + "\n")
        logger.info("Promoted %d dataset folders for run %s", len(promoted), self.run_id)
        return promoted
