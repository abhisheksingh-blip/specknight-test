"""Static map of Amazon marketplaces: currency, local time zone and SP-API endpoint.

The time zone drives ``purchase_date_local`` (used to reconcile with Seller Central
reports) and the currency drives the ``unknown_currency`` quality rule.
"""

from __future__ import annotations

from dataclasses import dataclass

NA = "https://sellingpartnerapi-na.amazon.com"
EU = "https://sellingpartnerapi-eu.amazon.com"
FE = "https://sellingpartnerapi-fe.amazon.com"


@dataclass(frozen=True)
class Marketplace:
    marketplace_id: str
    country: str
    currency_code: str
    time_zone: str
    region_endpoint: str
    marketplace_name: str


_ALL = [
    # North America
    Marketplace("ATVPDKIKX0DER", "US", "USD", "America/Los_Angeles", NA, "Amazon.com"),
    Marketplace("A2EUQ1WTGCTBG2", "CA", "CAD", "America/Los_Angeles", NA, "Amazon.ca"),
    Marketplace("A1AM78C64UM0Y8", "MX", "MXN", "America/Mexico_City", NA, "Amazon.com.mx"),
    Marketplace("A2Q3Y263D00KWC", "BR", "BRL", "America/Sao_Paulo", NA, "Amazon.com.br"),
    # Europe, Middle East, India
    Marketplace("A1F83G8C2ARO7P", "GB", "GBP", "Europe/London", EU, "Amazon.co.uk"),
    Marketplace("A1PA6795UKMFR9", "DE", "EUR", "Europe/Berlin", EU, "Amazon.de"),
    Marketplace("A13V1IB3VIYZZH", "FR", "EUR", "Europe/Paris", EU, "Amazon.fr"),
    Marketplace("APJ6JRA9NG5V4", "IT", "EUR", "Europe/Rome", EU, "Amazon.it"),
    Marketplace("A1RKKUPIHCS9HS", "ES", "EUR", "Europe/Madrid", EU, "Amazon.es"),
    Marketplace("A1805IZSGTT6HS", "NL", "EUR", "Europe/Amsterdam", EU, "Amazon.nl"),
    Marketplace("AMEN7PMS3EDWL", "BE", "EUR", "Europe/Brussels", EU, "Amazon.com.be"),
    Marketplace("A2NODRKZP88ZB9", "SE", "SEK", "Europe/Stockholm", EU, "Amazon.se"),
    Marketplace("A1C3SOZRARQ6R3", "PL", "PLN", "Europe/Warsaw", EU, "Amazon.pl"),
    Marketplace("A33AVAJ2PDY3EV", "TR", "TRY", "Europe/Istanbul", EU, "Amazon.com.tr"),
    Marketplace("A2VIGQ35RCS4UG", "AE", "AED", "Asia/Dubai", EU, "Amazon.ae"),
    Marketplace("A17E79C6D8DWNP", "SA", "SAR", "Asia/Riyadh", EU, "Amazon.sa"),
    Marketplace("A21TJRUUN4KGV", "IN", "INR", "Asia/Kolkata", EU, "Amazon.in"),
    # Far East
    Marketplace("A1VC38T7YXB528", "JP", "JPY", "Asia/Tokyo", FE, "Amazon.co.jp"),
    Marketplace("A39IBJ37TRP1C6", "AU", "AUD", "Australia/Sydney", FE, "Amazon.com.au"),
    Marketplace("A19VAU5U5O7RUS", "SG", "SGD", "Asia/Singapore", FE, "Amazon.sg"),
]

MARKETPLACES: dict[str, Marketplace] = {m.marketplace_id: m for m in _ALL}


def get(marketplace_id: str) -> Marketplace:
    try:
        return MARKETPLACES[marketplace_id]
    except KeyError:
        raise KeyError(f"Unknown Amazon marketplace ID {marketplace_id!r}; add it to marketplaces.py") from None


def endpoint_for(marketplace_id: str) -> str:
    return get(marketplace_id).region_endpoint


def currency_for(marketplace_id: str) -> str:
    return get(marketplace_id).currency_code


def allowed_currencies(marketplace_ids: list[str]) -> list[str]:
    """Sorted, de-duplicated currencies of the given marketplaces."""
    return sorted({currency_for(m) for m in marketplace_ids})


def time_zone_by_id() -> dict[str, str]:
    return {m.marketplace_id: m.time_zone for m in _ALL}


def currency_by_id() -> dict[str, str]:
    return {m.marketplace_id: m.currency_code for m in _ALL}


def time_zone_by_name() -> dict[str, str]:
    """Settlement reports carry ``marketplace-name`` (e.g. ``Amazon.com``), not an ID."""
    return {m.marketplace_name: m.time_zone for m in _ALL}


def id_by_name() -> dict[str, str]:
    return {m.marketplace_name: m.marketplace_id for m in _ALL}


def parse_ids(value: str | None) -> list[str]:
    """Split a comma-separated parameter, dropping blanks."""
    return [v.strip() for v in (value or "").split(",") if v.strip()]
