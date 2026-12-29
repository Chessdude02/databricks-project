"""Save current Azure list prices for the Phase 1 options to docs/data/.

Source: Azure Retail Prices API (public, no login):
  https://prices.azure.com/api/retail/prices?api-version=2023-01-01-preview
Prices are pay-as-you-go list prices in USD. Azure for Students credit is spent at these
rates (unverified: Microsoft does not publish a separate student price list).

Writes docs/data/azure_prices_<YYYY-MM-DD>.csv (one row per price item, with the filter
used) so every $/hour in docs/01_environment.md can be traced to a row.

Usage: python scripts/azure_prices.py --regions eastus eastus2 westus2 ...
"""

from __future__ import annotations

import argparse
import csv
from datetime import date
from pathlib import Path

import requests

API = "https://prices.azure.com/api/retail/prices"
API_VERSION = "2023-01-01-preview"
OUT_DIR = Path(__file__).resolve().parents[1] / "docs" / "data"

# Linux VM sizes that a Spark cluster on a small student quota could use.
VM_SKUS = [
    "Standard_D4s_v5",
    "Standard_D4as_v5",
    "Standard_E4s_v5",
    "Standard_E4as_v5",
    "Standard_D8s_v5",
    "Standard_D8as_v5",
    "Standard_F4s_v2",
    "Standard_D4ds_v5",
    "Standard_DS3_v2",
    "Standard_DS4_v2",
    "Standard_E8s_v5",
]


def query(filter_expr: str) -> list[dict]:
    items, url = [], API
    params = {"api-version": API_VERSION, "$filter": filter_expr}
    while url:
        r = requests.get(url, params=params, timeout=60)
        r.raise_for_status()
        body = r.json()
        items.extend(body.get("Items", []))
        url, params = body.get("NextPageLink"), None  # next link already has the query
    return items


def filters(region: str) -> list[tuple[str, str]]:
    """(label, OData filter) pairs for one region."""
    vm_list = " or ".join(f"armSkuName eq '{s}'" for s in VM_SKUS)
    return [
        (
            "vm",
            f"serviceName eq 'Virtual Machines' and armRegionName eq '{region}' "
            f"and priceType eq 'Consumption' and ({vm_list})",
        ),
        (
            "databricks",
            f"serviceName eq 'Azure Databricks' and armRegionName eq '{region}' "
            f"and priceType eq 'Consumption'",
        ),
        (
            "hdinsight",
            f"serviceName eq 'HDInsight' and armRegionName eq '{region}' "
            f"and priceType eq 'Consumption'",
        ),
        (
            "synapse_spark",
            f"serviceName eq 'Azure Synapse Analytics' and armRegionName eq "
            f"'{region}' and priceType eq 'Consumption' "
            f"and contains(productName, 'Spark')",
        ),
        (
            "public_ip",
            f"serviceName eq 'Virtual Network' and armRegionName eq '{region}' "
            f"and priceType eq 'Consumption' and productName eq 'IP Addresses'",
        ),
        (
            "managed_disk",
            f"serviceName eq 'Storage' and armRegionName eq '{region}' "
            f"and priceType eq 'Consumption' "
            f"and productName eq 'Standard SSD Managed Disks'",
        ),
        (
            "storage_adls",
            f"serviceName eq 'Storage' and armRegionName eq '{region}' "
            f"and priceType eq 'Consumption' "
            f"and productName eq 'General Block Blob v2 Hierarchical Namespace'",
        ),
    ]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--regions", nargs="+", default=["eastus", "eastus2", "westus2"])
    args = ap.parse_args()

    rows = []
    for region in args.regions:
        for label, flt in filters(region):
            items = query(flt)
            print(f"{region:10s} {label:14s} {len(items):4d} items")
            for i in items:
                rows.append(
                    {
                        "captured_on": date.today().isoformat(),
                        "group": label,
                        "region": region,
                        "service": i.get("serviceName"),
                        "product": i.get("productName"),
                        "sku": i.get("skuName"),
                        "arm_sku": i.get("armSkuName"),
                        "meter": i.get("meterName"),
                        "price_usd": i.get("retailPrice"),
                        "unit": i.get("unitOfMeasure"),
                        "effective_from": (i.get("effectiveStartDate") or "")[:10],
                        "api_filter": flt,
                    }
                )

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out = OUT_DIR / f"azure_prices_{date.today().isoformat()}.csv"
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    print(f"{len(rows)} rows -> {out}")


if __name__ == "__main__":
    main()
