"""Shared setup for the lead scoring (TES-1) tests: puts lead_scoring/src on the import path."""

from __future__ import annotations

import os
import sys

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
BUNDLE = os.path.join(REPO, "lead_scoring")
CONFIG_DIR = os.path.join(BUNDLE, "config")
FIXTURE_CSV = os.path.join(REPO, "tests", "fixtures", "leads_sample.csv")

_SRC = os.path.join(BUNDLE, "src")
if _SRC not in sys.path:
    sys.path.insert(0, _SRC)


def read(*parts: str) -> str:
    with open(os.path.join(BUNDLE, *parts), encoding="utf-8") as fh:
        return fh.read()


def load_yaml(*parts: str):
    import yaml

    return yaml.safe_load(read(*parts))


def rules():
    from lead_scoring import config

    return config.load_scoring_rules()


def column_map():
    from lead_scoring import config

    return config.load_column_map()
