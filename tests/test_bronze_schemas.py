"""Column mapping: every real TLC file schema must fit, unknown drift must stop."""

import csv
from collections import defaultdict
from pathlib import Path

import pytest

from src.bronze.schemas import BRONZE_SCHEMAS, SchemaDriftError, plan_columns

SCHEMAS_CSV = Path(__file__).resolve().parents[1] / "docs" / "data" / "tlc_schemas.csv"


def _real_schemas():
    files = defaultdict(list)
    with open(SCHEMAS_CSV) as f:
        for r in csv.DictReader(f):
            if r["dataset"] in BRONZE_SCHEMAS:
                files[(r["dataset"], r["year_month"])].append((r["column"], r["type"]))
    return files


def _yellow_2026():
    return list(_real_schemas()[("yellow", "2026-06")])


def test_every_real_file_schema_maps():
    files = _real_schemas()
    assert len(files) == 141 + 92 + 141  # yellow + fhvhv + green files since 2015
    for (dataset, _), columns in files.items():
        plans = plan_columns(dataset, columns)
        assert [p.target for p in plans] == list(BRONZE_SCHEMAS[dataset])
        assert sum(p.source is not None for p in plans) == len(columns)  # nothing dropped


def test_case_only_rename_is_mapped():
    plan = {p.target: p for p in plan_columns("yellow", _yellow_2026())}
    assert plan["airport_fee"].source == "Airport_fee"


def test_unknown_column_stops():
    with pytest.raises(SchemaDriftError, match="unknown column new_fee"):
        plan_columns("yellow", _yellow_2026() + [("new_fee", "double")])


def test_missing_required_column_stops():
    columns = [c for c in _yellow_2026() if c[0] != "fare_amount"]
    with pytest.raises(SchemaDriftError, match="missing column fare_amount"):
        plan_columns("yellow", columns)


def test_type_that_does_not_fit_stops():
    columns = [(n, "string" if n == "fare_amount" else t) for n, t in _yellow_2026()]
    with pytest.raises(SchemaDriftError, match="fare_amount: string cannot become double"):
        plan_columns("yellow", columns)
