"""Quality rules (AC-8), shared by the pipeline and the unit tests.

Each rule is a Spark SQL predicate that is TRUE when a bronze row FAILS the rule.
Rules are evaluated in order and the first failing rule becomes ``reject_reason``.
Bronze columns are all strings, so every predicate works on raw text.
"""

from __future__ import annotations

import re

from amazon_sales.extract import marketplaces

DATASETS = ("order_lines", "returns_fba", "returns_mfn", "settlement", "listings", "catalog_items")

ORDER_MONEY_COLUMNS = (
    "item_price",
    "item_tax",
    "shipping_price",
    "shipping_tax",
    "shipping_discount",
    "promotion_discount",
)

_CURRENCY_RE = re.compile(r"^[A-Z]{3}$")


def ts_expr(column: str) -> str:
    """Parse an Amazon timestamp: ISO-8601 (APIs) or the report formats with a zone suffix."""
    return (
        f"coalesce(try_to_timestamp({column}), "
        f"try_to_timestamp({column}, 'yyyy-MM-dd HH:mm:ss z'), "
        f"try_to_timestamp({column}, 'dd.MM.yyyy HH:mm:ss z'), "
        f"try_to_timestamp({column}, 'yyyy-MM-dd''T''HH:mm:ssXXX'))"
    )


def decimal_expr(column: str) -> str:
    """Amount text to DECIMAL(18,2); blank means NULL, unparseable text means NULL."""
    return f"try_cast(nullif(trim({column}), '') AS DECIMAL(18,2))"


def _missing(column: str) -> str:
    return f"({column} IS NULL OR trim({column}) = '')"


def _unparseable(columns: tuple[str, ...] | list[str]) -> str:
    parts = [f"(nullif(trim({c}), '') IS NOT NULL AND {decimal_expr(c)} IS NULL)" for c in columns]
    return "(" + " OR ".join(parts) + ")"


def _unknown_currency(allowed: list[str], check_marketplace: bool) -> str:
    in_list = ", ".join(f"'{c}'" for c in allowed)
    predicate = f"(currency_code IS NOT NULL AND (currency_code NOT IN ({in_list})"
    if check_marketplace:
        mapping = " ".join(
            f"WHEN '{mid}' THEN '{cur}'" for mid, cur in sorted(marketplaces.currency_by_id().items())
        )
        predicate += f" OR coalesce(currency_code <> CASE marketplace_id {mapping} END, false)"
    return predicate + "))"


def rules_for(dataset: str, allowed_currencies: list[str]) -> dict[str, str]:
    """Ordered ``{rule_name: failure_predicate}`` for a bronze dataset."""
    if dataset not in DATASETS:
        raise ValueError(f"Unknown dataset {dataset!r}")
    if not allowed_currencies:
        raise ValueError("allowed_currencies must not be empty")
    for c in allowed_currencies:
        if not _CURRENCY_RE.match(c):
            raise ValueError(f"Invalid currency code {c!r}")

    if dataset == "order_lines":
        return {
            "missing_order_id": _missing("amazon_order_id"),
            "missing_order_item_id": _missing("order_item_id"),
            "missing_purchase_date": f"({ts_expr('purchase_date')} IS NULL)",
            "unparseable_amount": _unparseable(ORDER_MONEY_COLUMNS),
            "unknown_currency": _unknown_currency(allowed_currencies, check_marketplace=True),
        }
    if dataset == "returns_fba":
        return {"missing_order_id": _missing("amazon_order_id")}
    if dataset == "returns_mfn":
        return {
            "missing_order_id": _missing("amazon_order_id"),
            "unparseable_amount": _unparseable(["refunded_amount"]),
            "unknown_currency": _unknown_currency(allowed_currencies, check_marketplace=False),
        }
    if dataset == "settlement":
        return {
            "missing_settlement_id": _missing("settlement_id"),
            "missing_order_id": f"(transaction_type IN ('Order', 'Refund') AND {_missing('amazon_order_id')})",
            "unparseable_amount": _unparseable(["amount"]),
            "unknown_currency": _unknown_currency(allowed_currencies, check_marketplace=False),
        }
    if dataset == "listings":
        return {
            "missing_sku": _missing("seller_sku"),
            "unparseable_amount": _unparseable(["price"]),
        }
    return {"missing_asin": _missing("asin")}  # catalog_items


def reject_reason_expr(dataset: str, allowed_currencies: list[str]) -> str:
    """``CASE`` expression naming the first failed rule, or NULL for a valid row."""
    whens = " ".join(f"WHEN {pred} THEN '{name}'" for name, pred in rules_for(dataset, allowed_currencies).items())
    return f"CASE {whens} ELSE CAST(NULL AS STRING) END"
