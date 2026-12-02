"""Layer reconciliation (AC-10): every bronze row is in silver or rejects, every silver lead is scored."""

from __future__ import annotations


def check_counts(bronze: int, silver: int, rejected: int, gold: int) -> bool:
    return bronze == silver + rejected and gold == silver


def mismatch_message(bronze: int, silver: int, rejected: int, gold: int) -> str:
    return (f"reconciliation failed: bronze={bronze}, silver={silver}, rejected={rejected}, gold={gold} "
            f"(expected bronze = silver + rejected and gold = silver)")
