#!/usr/bin/env python3
"""
Azure Analytics Procurement / Supplier Synthetic Data Generator
--------------------------------------------------------------
Creates realistic, analytics-friendly synthetic procurement data for:
- Azure Data Lake Gen2 raw landing zone
- Azure Data Factory ingestion / orchestration practice
- Azure Databricks bronze/silver/gold processing
- Power BI semantic modeling and KPI dashboards

Outputs monthly CSV drops by domain, plus reference/master data, reject-worthy
records, and a data dictionary.

Author: OpenAI ChatGPT
Python: 3.10+

Usage:
  python azure_procurement_synthetic_data_generator.py \
      --output-dir ./synthetic-procurement-data \
      --start-date 2024-01-01 \
      --months 24 \
      --suppliers 200 \
      --plants 20 \
      --categories 25 \
      --target-pos 20000

Optional:
  --seed 42
  --currency-mode multi
  --dirty-rate 0.10
  --profile poc

Design notes:
- Generates master data first, then transactions.
- Uses controlled business distributions instead of pure randomness.
- Injects defects after clean generation.
- Writes monthly CSV files into raw/procurement/<domain>/ paths.
- Includes audit metadata columns helpful for bronze/silver/gold pipelines.
"""

from __future__ import annotations

import argparse
import calendar
import csv
import json
import math
import random
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

try:
    import pandas as pd
except ImportError as exc:  # pragma: no cover
    raise SystemExit(
        "This script requires pandas. Install with: pip install pandas"
    ) from exc


# ------------------------------
# Configuration models
# ------------------------------

@dataclass(frozen=True)
class GeneratorConfig:
    output_dir: Path
    start_date: date
    months: int
    suppliers: int
    plants: int
    categories: int
    target_pos: int
    seed: int
    dirty_rate: float
    currency_mode: str
    profile: str


# ------------------------------
# Helpers
# ------------------------------


def daterange_months(start: date, months: int) -> List[date]:
    values: List[date] = []
    year = start.year
    month = start.month
    for _ in range(months):
        values.append(date(year, month, 1))
        month += 1
        if month > 12:
            month = 1
            year += 1
    return values



def month_start_end(d: date) -> Tuple[date, date]:
    last_day = calendar.monthrange(d.year, d.month)[1]
    return d.replace(day=1), d.replace(day=last_day)



def random_date_between(rng: random.Random, start: date, end: date) -> date:
    days = (end - start).days
    if days <= 0:
        return start
    return start + timedelta(days=rng.randint(0, days))



def choice_weighted(rng: random.Random, items: Sequence[Any], weights: Sequence[float]) -> Any:
    return rng.choices(items, weights=weights, k=1)[0]



def ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)



def month_key(d: date) -> str:
    return f"{d.year:04d}_{d.month:02d}"



def to_iso(value: Any) -> Any:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value



def write_csv(df: pd.DataFrame, filepath: Path) -> None:
    ensure_dir(filepath.parent)
    df.to_csv(filepath, index=False, quoting=csv.QUOTE_MINIMAL)



def money(value: float) -> float:
    return round(value, 2)


# ------------------------------
# Domain vocabularies
# ------------------------------

REGIONS = [
    "North America",
    "Europe",
    "Asia Pacific",
    "Latin America",
]

COUNTRIES_BY_REGION = {
    "North America": ["United States", "Canada", "Mexico"],
    "Europe": ["Germany", "United Kingdom", "France", "Netherlands", "Poland"],
    "Asia Pacific": ["India", "China", "Japan", "Singapore", "Australia", "Vietnam"],
    "Latin America": ["Brazil", "Argentina", "Chile", "Colombia"],
}

US_STATES = [
    "IL", "GA", "TX", "CA", "OH", "NC", "PA", "AZ", "TN", "MO",
    "VA", "WI", "FL", "NJ", "IN", "MN", "CO", "MI", "WA", "MA",
]

CITY_BY_REGION = {
    "North America": ["Chicago", "Atlanta", "Dallas", "Phoenix", "Toronto", "Monterrey"],
    "Europe": ["Berlin", "London", "Paris", "Amsterdam", "Warsaw"],
    "Asia Pacific": ["Bengaluru", "Tokyo", "Singapore", "Sydney", "Ho Chi Minh City"],
    "Latin America": ["Sao Paulo", "Bogota", "Santiago", "Buenos Aires"],
}

CATEGORIES_DEFAULT = [
    ("CAT001", "Packaging", "Direct Materials"),
    ("CAT002", "Ingredients", "Direct Materials"),
    ("CAT003", "Logistics", "Operations"),
    ("CAT004", "Maintenance", "Operations"),
    ("CAT005", "IT Hardware", "Technology"),
    ("CAT006", "IT Software", "Technology"),
    ("CAT007", "Marketing", "Services"),
    ("CAT008", "Professional Services", "Services"),
    ("CAT009", "Cleaning Supplies", "Operations"),
    ("CAT010", "Cold Chain Equipment", "Operations"),
    ("CAT011", "Safety Gear", "Operations"),
    ("CAT012", "Office Supplies", "General"),
    ("CAT013", "Energy", "Utilities"),
    ("CAT014", "Spare Parts", "Maintenance"),
    ("CAT015", "Fleet Services", "Logistics"),
    ("CAT016", "Beverage Inputs", "Direct Materials"),
    ("CAT017", "Food Preparation Equipment", "Operations"),
    ("CAT018", "Storage Racking", "Operations"),
    ("CAT019", "Security Services", "Services"),
    ("CAT020", "Training Services", "Services"),
    ("CAT021", "Consulting", "Services"),
    ("CAT022", "Uniforms", "Operations"),
    ("CAT023", "Waste Management", "Operations"),
    ("CAT024", "Refrigeration Parts", "Maintenance"),
    ("CAT025", "Data Services", "Technology"),
    ("CAT026", "Telecom", "Technology"),
    ("CAT027", "Insurance Services", "Services"),
    ("CAT028", "Transportation Fuel", "Logistics"),
    ("CAT029", "Labels & Printing", "Packaging"),
    ("CAT030", "Kitchen Consumables", "Operations"),
]

BUYERS = [
    "Ava Johnson", "Liam Patel", "Emma Brown", "Noah Garcia", "Olivia Nguyen",
    "Elijah Davis", "Sophia Wilson", "Lucas Thomas", "Mia Anderson", "James Miller",
]

PAYMENT_TERMS = ["NET_15", "NET_30", "NET_45", "NET_60"]
SUPPLIER_TYPES = ["Manufacturer", "Distributor", "Logistics", "Services", "Technology"]
PO_STATUS = ["APPROVED", "CLOSED", "RECEIVED", "PARTIAL", "CANCELLED"]
PAYMENT_STATUS = ["PAID", "PENDING", "ON_HOLD", "DISPUTED"]
DEFECT_TYPES = ["Packaging Damage", "Temperature Excursion", "Label Error", "Short Shipment", "Specification Deviation"]
SEVERITY = ["LOW", "MEDIUM", "HIGH", "CRITICAL"]
CURRENCIES_SINGLE = ["USD"]
CURRENCIES_MULTI = ["USD", "EUR", "GBP", "CAD", "MXN", "INR", "SGD", "AUD"]

ITEM_WORDS = [
    "Premium", "Industrial", "Standard", "Advanced", "High-Grade", "Eco", "Bulk",
    "Regional", "Global", "Certified", "Rapid", "Durable", "Smart", "Secure",
]

ITEM_NOUNS = [
    "Container", "Film", "Wrap", "Valve", "Sensor", "Adapter", "Module", "Crate",
    "Ingredient Mix", "Cleaning Kit", "Cooling Unit", "Filter", "Label Roll", "Tablet",
    "Access Panel", "Cable", "Fuel Additive", "Protective Apron", "Tray", "Rack",
]


# ------------------------------
# Main generator
# ------------------------------

class ProcurementDataGenerator:
    def __init__(self, cfg: GeneratorConfig):
        self.cfg = cfg
        self.rng = random.Random(cfg.seed)
        self.batch_id = f"BATCH-{cfg.start_date.strftime('%Y%m%d')}-{cfg.seed}"
        self.currencies = CURRENCIES_MULTI if cfg.currency_mode == "multi" else CURRENCIES_SINGLE
        self.months = daterange_months(cfg.start_date, cfg.months)

        self.story_suppliers: Dict[str, str] = {}
        self.story_plants: Dict[str, str] = {}
        self.story_categories: Dict[str, str] = {}

        self.suppliers_df: pd.DataFrame = pd.DataFrame()
        self.supplier_contacts_df: pd.DataFrame = pd.DataFrame()
        self.plants_df: pd.DataFrame = pd.DataFrame()
        self.categories_df: pd.DataFrame = pd.DataFrame()
        self.items_df: pd.DataFrame = pd.DataFrame()
        self.budgets_df: pd.DataFrame = pd.DataFrame()
        self.supplier_history_df: pd.DataFrame = pd.DataFrame()

    # ---------- orchestration ----------
    def run(self) -> None:
        ensure_dir(self.cfg.output_dir)
        self._build_reference_data()
        self._write_reference_data()
        monthly_outputs = self._build_monthly_transactions()
        self._write_monthly_outputs(monthly_outputs)
        self._write_documentation(monthly_outputs)

    # ---------- reference data ----------
    def _build_reference_data(self) -> None:
        self.categories_df = self._gen_categories()
        self.plants_df = self._gen_plants()
        self.suppliers_df = self._gen_suppliers()
        self.supplier_contacts_df = self._gen_supplier_contacts()
        self.items_df = self._gen_items()
        self.budgets_df = self._gen_budgets()
        self.supplier_history_df = self._gen_supplier_history()

    def _gen_categories(self) -> pd.DataFrame:
        selected = CATEGORIES_DEFAULT[: self.cfg.categories]
        records: List[Dict[str, Any]] = []
        high_spend = {"Packaging", "Ingredients", "Logistics", "Cold Chain Equipment", "Beverage Inputs"}
        seasonal = {"Packaging", "Marketing", "Labels & Printing", "Kitchen Consumables"}

        for cat_id, cat_name, parent in selected:
            spend_band = "HIGH" if cat_name in high_spend else ("MEDIUM" if parent in {"Operations", "Services"} else "LOW")
            records.append({
                "category_id": cat_id,
                "category_name": cat_name,
                "parent_category": parent,
                "spend_band": spend_band,
                "seasonality_flag": cat_name in seasonal,
                "active_flag": "Y",
                "source_file_name": "category_master.csv",
                "batch_id": self.batch_id,
                "created_timestamp": datetime.utcnow().isoformat(),
            })

        df = pd.DataFrame(records)
        if not df.empty:
            self.story_categories[df.iloc[0]["category_id"]] = "High spend category with strong Q4 seasonality"
            if len(df) > 1:
                self.story_categories[df.iloc[1]["category_id"]] = "Stable demand baseline category"
            if len(df) > 2:
                self.story_categories[df.iloc[2]["category_id"]] = "Operational category with variance across plants"
        return df

    def _gen_plants(self) -> pd.DataFrame:
        records: List[Dict[str, Any]] = []
        for i in range(1, self.cfg.plants + 1):
            region = choice_weighted(self.rng, REGIONS, [0.45, 0.20, 0.25, 0.10])
            country = self.rng.choice(COUNTRIES_BY_REGION[region])
            state = self.rng.choice(US_STATES) if country == "United States" else "N/A"
            city = self.rng.choice(CITY_BY_REGION[region])
            plant_id = f"PLT{i:03d}"
            size_band = choice_weighted(self.rng, ["LARGE", "MEDIUM", "SMALL"], [0.25, 0.50, 0.25])
            records.append({
                "plant_id": plant_id,
                "plant_name": f"{city} {size_band.title()} Distribution Center",
                "city": city,
                "state": state,
                "country": country,
                "region": region,
                "size_band": size_band,
                "active_flag": "Y",
                "source_file_name": "plant_master.csv",
                "batch_id": self.batch_id,
                "created_timestamp": datetime.utcnow().isoformat(),
            })

        df = pd.DataFrame(records)
        if not df.empty:
            self.story_plants[df.iloc[0]["plant_id"]] = "Overspends budget in several quarters"
            if len(df) > 1:
                self.story_plants[df.iloc[1]["plant_id"]] = "Operationally stable reference plant"
        return df

    def _gen_suppliers(self) -> pd.DataFrame:
        records: List[Dict[str, Any]] = []
        performance_groups = ["excellent", "average", "poor", "volatile"]
        perf_weights = [0.15, 0.60, 0.15, 0.10]
        risk_weights = [0.25, 0.45, 0.20, 0.10]
        risk_labels = ["LOW", "MEDIUM", "HIGH", "CRITICAL"]

        for i in range(1, self.cfg.suppliers + 1):
            supplier_id = f"SUP{i:04d}"
            region = choice_weighted(self.rng, REGIONS, [0.40, 0.20, 0.30, 0.10])
            country = self.rng.choice(COUNTRIES_BY_REGION[region])
            supplier_type = choice_weighted(self.rng, SUPPLIER_TYPES, [0.30, 0.25, 0.15, 0.15, 0.15])
            tier = choice_weighted(self.rng, ["STRATEGIC", "PREFERRED", "STANDARD", "LONG_TAIL"], [0.10, 0.20, 0.40, 0.30])
            performance_group = choice_weighted(self.rng, performance_groups, perf_weights)
            spend_weight = {
                "STRATEGIC": self.rng.uniform(1.8, 3.2),
                "PREFERRED": self.rng.uniform(1.0, 2.0),
                "STANDARD": self.rng.uniform(0.4, 1.2),
                "LONG_TAIL": self.rng.uniform(0.1, 0.5),
            }[tier]
            records.append({
                "supplier_id": supplier_id,
                "supplier_name": f"{country.split()[0]} {supplier_type} Partner {i:03d}",
                "supplier_type": supplier_type,
                "country": country,
                "region": region,
                "payment_terms": choice_weighted(self.rng, PAYMENT_TERMS, [0.15, 0.55, 0.20, 0.10]),
                "active_flag": "Y",
                "onboarding_date": random_date_between(self.rng, date(2019, 1, 1), self.cfg.start_date - timedelta(days=1)),
                "risk_rating": choice_weighted(self.rng, risk_labels, risk_weights),
                "tier": tier,
                "performance_group": performance_group,
                "spend_weight": round(spend_weight, 4),
                "source_file_name": "supplier_master.csv",
                "batch_id": self.batch_id,
                "created_timestamp": datetime.utcnow().isoformat(),
            })

        df = pd.DataFrame(records)
        df = df.sort_values(["tier", "supplier_id"]).reset_index(drop=True)
        if not df.empty:
            self.story_suppliers[df.iloc[0]["supplier_id"]] = "High spend supplier that gets steadily worse on delivery in later months"
            if len(df) > 1:
                self.story_suppliers[df.iloc[1]["supplier_id"]] = "On-time supplier with rising defect incidents"
            if len(df) > 2:
                self.story_suppliers[df.iloc[2]["supplier_id"]] = "Cost-effective supplier with invoice mismatches"
            if len(df) > 3:
                self.story_suppliers[df.iloc[3]["supplier_id"]] = "Supplier that improves after first year"
        return df

    def _gen_supplier_contacts(self) -> pd.DataFrame:
        records: List[Dict[str, Any]] = []
        for _, row in self.suppliers_df.iterrows():
            primary_name = row["supplier_name"].replace("Partner", "Contact")
            for idx, role in enumerate(["Sales", "Operations"]):
                records.append({
                    "supplier_contact_id": f"SC-{row['supplier_id']}-{idx+1}",
                    "supplier_id": row["supplier_id"],
                    "contact_name": f"{primary_name} {role}",
                    "email": f"{row['supplier_id'].lower()}_{role.lower()}@example.com",
                    "phone": f"+1-555-{self.rng.randint(100,999)}-{self.rng.randint(1000,9999)}",
                    "role": role,
                    "active_flag": "Y",
                    "source_file_name": "supplier_contacts.csv",
                    "batch_id": self.batch_id,
                    "created_timestamp": datetime.utcnow().isoformat(),
                })
        return pd.DataFrame(records)

    def _gen_items(self) -> pd.DataFrame:
        records: List[Dict[str, Any]] = []
        item_count_per_category = 8
        for _, cat in self.categories_df.iterrows():
            for i in range(1, item_count_per_category + 1):
                item_id = f"ITM-{cat['category_id']}-{i:03d}"
                records.append({
                    "item_id": item_id,
                    "category_id": cat["category_id"],
                    "item_description": f"{self.rng.choice(ITEM_WORDS)} {self.rng.choice(ITEM_NOUNS)}",
                    "unit_of_measure": choice_weighted(self.rng, ["EA", "BOX", "CASE", "PALLET", "KG", "LITER"], [0.35, 0.15, 0.15, 0.05, 0.15, 0.15]),
                    "standard_cost": money(self.rng.uniform(3, 1200)),
                    "active_flag": "Y",
                    "source_file_name": "item_master.csv",
                    "batch_id": self.batch_id,
                    "created_timestamp": datetime.utcnow().isoformat(),
                })
        return pd.DataFrame(records)

    def _gen_budgets(self) -> pd.DataFrame:
        records: List[Dict[str, Any]] = []
        overspend_plant = self.plants_df.iloc[0]["plant_id"] if not self.plants_df.empty else None

        for month in self.months:
            month_num = month.month
            seasonal_factor = 1.20 if month_num in {11, 12} else (1.08 if month_num in {3, 6, 9} else 1.0)
            for _, plant in self.plants_df.iterrows():
                for _, cat in self.categories_df.iterrows():
                    spend_band = cat["spend_band"]
                    base = {
                        "HIGH": self.rng.uniform(150000, 400000),
                        "MEDIUM": self.rng.uniform(50000, 140000),
                        "LOW": self.rng.uniform(12000, 45000),
                    }[spend_band]
                    multiplier = seasonal_factor
                    if plant["plant_id"] == overspend_plant and cat["category_name"] in {"Packaging", "Ingredients", "Logistics"}:
                        multiplier *= 0.88
                    records.append({
                        "budget_id": f"BUD-{plant['plant_id']}-{cat['category_id']}-{month_key(month)}",
                        "plant_id": plant["plant_id"],
                        "category_id": cat["category_id"],
                        "fiscal_month": month.isoformat(),
                        "budget_amount": money(base * multiplier),
                        "currency_code": "USD",
                        "source_file_name": f"budgets_{month_key(month)}.csv",
                        "batch_id": self.batch_id,
                        "created_timestamp": datetime.utcnow().isoformat(),
                    })
        return pd.DataFrame(records)

    def _gen_supplier_history(self) -> pd.DataFrame:
        records: List[Dict[str, Any]] = []
        if self.suppliers_df.empty:
            return pd.DataFrame(records)

        chosen = self.suppliers_df.head(min(12, len(self.suppliers_df)))
        for i, (_, supplier) in enumerate(chosen.iterrows()):
            eff1 = self.cfg.start_date + timedelta(days=30 * (2 + i % 4))
            eff2 = self.cfg.start_date + timedelta(days=30 * (10 + i % 6))
            records.append({
                "history_id": f"SH-{supplier['supplier_id']}-1",
                "supplier_id": supplier["supplier_id"],
                "change_effective_date": eff1.isoformat(),
                "change_type": "PAYMENT_TERMS_CHANGE",
                "old_value": supplier["payment_terms"],
                "new_value": "NET_45" if supplier["payment_terms"] != "NET_45" else "NET_60",
                "source_file_name": "supplier_history.csv",
                "batch_id": self.batch_id,
                "created_timestamp": datetime.utcnow().isoformat(),
            })
            records.append({
                "history_id": f"SH-{supplier['supplier_id']}-2",
                "supplier_id": supplier["supplier_id"],
                "change_effective_date": eff2.isoformat(),
                "change_type": "RISK_RATING_CHANGE",
                "old_value": supplier["risk_rating"],
                "new_value": choice_weighted(self.rng, ["LOW", "MEDIUM", "HIGH"], [0.2, 0.5, 0.3]),
                "source_file_name": "supplier_history.csv",
                "batch_id": self.batch_id,
                "created_timestamp": datetime.utcnow().isoformat(),
            })
        return pd.DataFrame(records)

    def _write_reference_data(self) -> None:
        ref_path = self.cfg.output_dir / "reference"
        write_csv(self.categories_df, ref_path / "categories.csv")
        write_csv(self.plants_df, ref_path / "plants.csv")
        write_csv(self.suppliers_df, ref_path / "suppliers.csv")
        write_csv(self.supplier_contacts_df, ref_path / "supplier_contacts.csv")
        write_csv(self.items_df, ref_path / "items.csv")
        write_csv(self.budgets_df, ref_path / "budgets.csv")
        write_csv(self.supplier_history_df, ref_path / "supplier_history.csv")

    # ---------- transaction generation ----------
    def _build_monthly_transactions(self) -> Dict[str, Dict[str, pd.DataFrame]]:
        outputs: Dict[str, Dict[str, pd.DataFrame]] = {}
        pos_per_month = self._allocate_pos_per_month()
        po_counter = 1
        receipt_counter = 1
        invoice_counter = 1
        defect_counter = 1

        top_suppliers = self.suppliers_df.sort_values("spend_weight", ascending=False).reset_index(drop=True)
        supplier_ids = top_suppliers["supplier_id"].tolist()
        supplier_weights = top_suppliers["spend_weight"].tolist()
        plant_weights = self.plants_df["size_band"].map({"LARGE": 1.8, "MEDIUM": 1.0, "SMALL": 0.6}).tolist()

        items_by_category = {
            cat_id: self.items_df[self.items_df["category_id"] == cat_id].to_dict("records")
            for cat_id in self.categories_df["category_id"].tolist()
        }
        cat_weight_map = self.categories_df["spend_band"].map({"HIGH": 3.0, "MEDIUM": 1.5, "LOW": 0.7}).tolist()

        deteriorating_supplier = next(iter(self.story_suppliers.keys()), None)
        defect_supplier = list(self.story_suppliers.keys())[1] if len(self.story_suppliers) > 1 else None
        invoice_supplier = list(self.story_suppliers.keys())[2] if len(self.story_suppliers) > 2 else None
        improving_supplier = list(self.story_suppliers.keys())[3] if len(self.story_suppliers) > 3 else None
        overspend_plant = next(iter(self.story_plants.keys()), None)

        total_months = len(self.months)

        for month_index, month in enumerate(self.months, start=1):
            month_start, month_end = month_start_end(month)
            po_headers: List[Dict[str, Any]] = []
            po_lines: List[Dict[str, Any]] = []
            receipts: List[Dict[str, Any]] = []
            invoices: List[Dict[str, Any]] = []
            defects: List[Dict[str, Any]] = []

            for _ in range(pos_per_month[month_key(month)]):
                plant = self._select_row_weighted(self.plants_df, plant_weights)
                supplier_id = choice_weighted(self.rng, supplier_ids, supplier_weights)
                supplier = self.suppliers_df[self.suppliers_df["supplier_id"] == supplier_id].iloc[0]
                po_number = f"PO{po_counter:08d}"
                po_counter += 1
                po_date = random_date_between(self.rng, month_start, month_end)
                approval_date = po_date + timedelta(days=self.rng.randint(0, 6))
                currency = choice_weighted(self.rng, self.currencies, [1.0] * len(self.currencies))
                status = choice_weighted(self.rng, PO_STATUS, [0.25, 0.35, 0.20, 0.15, 0.05])
                line_count = max(1, min(8, int(round(self.rng.triangular(1, 8, 4)))))
                buyer = self.rng.choice(BUYERS)

                header_line_amounts: List[float] = []
                po_line_records: List[Dict[str, Any]] = []
                po_receipts: List[Dict[str, Any]] = []
                po_defects: List[Dict[str, Any]] = []

                for line_num in range(1, line_count + 1):
                    cat_row = self._select_row_weighted(self.categories_df, cat_weight_map)
                    item = self.rng.choice(items_by_category[cat_row["category_id"]])
                    ordered_qty = self._ordered_qty_for_category(cat_row["category_name"])
                    unit_price = self._price_for_category(cat_row["category_name"], float(item["standard_cost"]))
                    promised_date = approval_date + timedelta(days=self._promised_lead_days(cat_row["category_name"]))

                    # Story shaping
                    if plant["plant_id"] == overspend_plant and cat_row["category_name"] in {"Packaging", "Ingredients", "Logistics"}:
                        ordered_qty = int(ordered_qty * self.rng.uniform(1.15, 1.45))
                    if supplier_id == deteriorating_supplier:
                        promised_date = promised_date + timedelta(days=0)  # keep promise, actual receipt worsens later
                    if supplier_id == improving_supplier and month_index > total_months // 2:
                        promised_date = promised_date - timedelta(days=self.rng.randint(0, 1))

                    line_amount = money(ordered_qty * unit_price)
                    header_line_amounts.append(line_amount)

                    line_record = {
                        "po_number": po_number,
                        "po_line_number": line_num,
                        "category_id": cat_row["category_id"],
                        "item_id": item["item_id"],
                        "item_description": item["item_description"],
                        "ordered_qty": ordered_qty,
                        "unit_price": money(unit_price),
                        "promised_date": promised_date.isoformat(),
                        "line_amount": line_amount,
                        "currency_code": currency,
                        "source_file_name": f"po_lines_{month_key(month)}.csv",
                        "batch_id": self.batch_id,
                        "created_timestamp": datetime.utcnow().isoformat(),
                    }
                    po_line_records.append(line_record)

                    # Receipts
                    receipt_pattern = choice_weighted(self.rng, [1, 2, 3], [0.65, 0.28, 0.07])
                    remaining_qty = ordered_qty
                    accepted_total = 0
                    rejected_total = 0
                    last_receipt_date = promised_date

                    for receipt_seq in range(1, receipt_pattern + 1):
                        if receipt_seq == receipt_pattern:
                            received_qty = remaining_qty
                        else:
                            received_qty = max(1, int(remaining_qty * self.rng.uniform(0.25, 0.65)))
                        remaining_qty -= received_qty

                        lateness_days = self._delivery_lateness_days(
                            supplier["performance_group"], month_index, total_months,
                            supplier_id == deteriorating_supplier,
                            supplier_id == improving_supplier,
                        )
                        receipt_date = promised_date + timedelta(days=lateness_days + max(0, receipt_seq - 1))
                        last_receipt_date = max(last_receipt_date, receipt_date)

                        reject_ratio = self._reject_ratio(supplier_id == defect_supplier, month_index, total_months)
                        rejected_qty = min(received_qty, int(round(received_qty * reject_ratio)))
                        accepted_qty = max(0, received_qty - rejected_qty)
                        accepted_total += accepted_qty
                        rejected_total += rejected_qty

                        po_receipts.append({
                            "receipt_id": f"RCPT{receipt_counter:09d}",
                            "po_number": po_number,
                            "po_line_number": line_num,
                            "receipt_date": receipt_date.isoformat(),
                            "received_qty": received_qty,
                            "warehouse_id": plant["plant_id"],
                            "accepted_qty": accepted_qty,
                            "rejected_qty": rejected_qty,
                            "source_file_name": f"receipts_{month_key(month)}.csv",
                            "batch_id": self.batch_id,
                            "created_timestamp": datetime.utcnow().isoformat(),
                        })
                        receipt_counter += 1

                        if rejected_qty > 0 and self.rng.random() < 0.60:
                            po_defects.append({
                                "event_id": f"DEF{defect_counter:09d}",
                                "supplier_id": supplier_id,
                                "po_number": po_number,
                                "po_line_number": line_num,
                                "defect_date": receipt_date.isoformat(),
                                "defect_type": choice_weighted(self.rng, DEFECT_TYPES, [0.20, 0.20, 0.20, 0.25, 0.15]),
                                "severity": choice_weighted(self.rng, SEVERITY, [0.35, 0.40, 0.20, 0.05]),
                                "defect_qty": rejected_qty,
                                "source_file_name": f"quality_events_{month_key(month)}.csv",
                                "batch_id": self.batch_id,
                                "created_timestamp": datetime.utcnow().isoformat(),
                            })
                            defect_counter += 1

                    if status == "CANCELLED":
                        accepted_total = 0
                        rejected_total = 0

                    line_record["final_received_qty"] = accepted_total + rejected_total
                    line_record["final_accepted_qty"] = accepted_total
                    line_record["final_rejected_qty"] = rejected_total
                    line_record["last_receipt_date"] = last_receipt_date.isoformat()

                po_total = money(sum(header_line_amounts))
                po_headers.append({
                    "po_number": po_number,
                    "plant_id": plant["plant_id"],
                    "supplier_id": supplier_id,
                    "po_date": po_date.isoformat(),
                    "approval_date": approval_date.isoformat(),
                    "buyer_name": buyer,
                    "currency_code": currency,
                    "total_amount": po_total,
                    "status": status,
                    "source_file_name": f"purchase_orders_{month_key(month)}.csv",
                    "batch_id": self.batch_id,
                    "created_timestamp": datetime.utcnow().isoformat(),
                })

                # Invoices: mostly 1 per PO, sometimes split or missing
                invoice_count = choice_weighted(self.rng, [0, 1, 2], [0.03, 0.84, 0.13])
                if status == "CANCELLED":
                    invoice_count = 0 if self.rng.random() < 0.9 else 1

                for inv_seq in range(invoice_count):
                    base_invoice_amount = po_total / invoice_count if invoice_count else po_total
                    variance = self.rng.uniform(-0.01, 0.015)
                    if supplier_id == invoice_supplier and self.rng.random() < 0.40:
                        variance = self.rng.uniform(0.03, 0.10)
                    invoice_amount = money(base_invoice_amount * (1 + variance))
                    invoice_date = approval_date + timedelta(days=self.rng.randint(3, 35))
                    invoices.append({
                        "invoice_id": f"INV{invoice_counter:09d}",
                        "supplier_id": supplier_id,
                        "po_number": po_number,
                        "invoice_date": invoice_date.isoformat(),
                        "invoice_amount": invoice_amount,
                        "tax_amount": money(invoice_amount * self.rng.uniform(0.03, 0.12)),
                        "payment_status": choice_weighted(self.rng, PAYMENT_STATUS, [0.58, 0.27, 0.08, 0.07]),
                        "currency_code": currency,
                        "source_file_name": f"invoices_{month_key(month)}.csv",
                        "batch_id": self.batch_id,
                        "created_timestamp": datetime.utcnow().isoformat(),
                    })
                    invoice_counter += 1

                po_lines.extend(po_line_records)
                receipts.extend(po_receipts)
                defects.extend(po_defects)

            month_outputs = {
                "purchase_orders": pd.DataFrame(po_headers),
                "po_lines": pd.DataFrame(po_lines),
                "receipts": pd.DataFrame(receipts),
                "invoices": pd.DataFrame(invoices),
                "quality_events": pd.DataFrame(defects),
            }
            month_outputs = self._inject_defects(month, month_outputs)
            outputs[month_key(month)] = month_outputs

        return outputs

    def _allocate_pos_per_month(self) -> Dict[str, int]:
        base_weights: List[float] = []
        for month in self.months:
            weight = 1.0
            if month.month in {11, 12}:
                weight *= 1.35
            if month.month in {3, 6, 9}:
                weight *= 1.10
            weight *= self.rng.uniform(0.92, 1.08)
            base_weights.append(weight)

        total_weight = sum(base_weights)
        raw_alloc = [self.cfg.target_pos * w / total_weight for w in base_weights]
        alloc = [int(math.floor(x)) for x in raw_alloc]
        remainder = self.cfg.target_pos - sum(alloc)
        fractions = sorted(enumerate([x - math.floor(x) for x in raw_alloc]), key=lambda x: x[1], reverse=True)
        for idx, _ in fractions[:remainder]:
            alloc[idx] += 1

        return {month_key(self.months[i]): alloc[i] for i in range(len(self.months))}

    def _ordered_qty_for_category(self, category_name: str) -> int:
        ranges = {
            "Packaging": (200, 2400),
            "Ingredients": (100, 1800),
            "Logistics": (1, 40),
            "IT Software": (5, 300),
            "Professional Services": (20, 200),
            "Cold Chain Equipment": (1, 25),
        }
        low, high = ranges.get(category_name, (5, 500))
        return self.rng.randint(low, high)

    def _price_for_category(self, category_name: str, standard_cost: float) -> float:
        factor = {
            "Packaging": self.rng.uniform(0.85, 1.15),
            "Ingredients": self.rng.uniform(0.90, 1.20),
            "Logistics": self.rng.uniform(150.0, 900.0),
            "IT Software": self.rng.uniform(20.0, 300.0),
            "Professional Services": self.rng.uniform(75.0, 240.0),
            "Cold Chain Equipment": self.rng.uniform(350.0, 3500.0),
        }.get(category_name, self.rng.uniform(0.90, 1.30))
        if category_name in {"Logistics", "IT Software", "Professional Services", "Cold Chain Equipment"}:
            return money(factor)
        return money(max(0.5, standard_cost * factor))

    def _promised_lead_days(self, category_name: str) -> int:
        ranges = {
            "Packaging": (5, 18),
            "Ingredients": (4, 14),
            "Logistics": (1, 5),
            "Cold Chain Equipment": (15, 45),
            "IT Hardware": (10, 30),
            "IT Software": (1, 10),
            "Professional Services": (7, 20),
        }
        low, high = ranges.get(category_name, (5, 20))
        return self.rng.randint(low, high)

    def _delivery_lateness_days(
        self,
        performance_group: str,
        month_index: int,
        total_months: int,
        deteriorating: bool,
        improving: bool,
    ) -> int:
        if deteriorating:
            return max(-1, int(round(-1 + (month_index / total_months) * self.rng.uniform(6, 18))))
        if improving:
            return int(round(self.rng.uniform(4, 12) * (1 - (month_index / total_months)))) - self.rng.randint(0, 2)

        ranges = {
            "excellent": (-2, 2),
            "average": (-1, 5),
            "poor": (2, 14),
            "volatile": (-3, 18),
        }
        low, high = ranges.get(performance_group, (-1, 5))
        return self.rng.randint(low, high)

    def _reject_ratio(self, defect_story: bool, month_index: int, total_months: int) -> float:
        base = self.rng.uniform(0.0, 0.03)
        if defect_story:
            base += (month_index / total_months) * self.rng.uniform(0.03, 0.10)
        return min(base, 0.35)

    def _select_row_weighted(self, df: pd.DataFrame, weights: Sequence[float]) -> pd.Series:
        idx = self.rng.choices(range(len(df)), weights=weights, k=1)[0]
        return df.iloc[idx]

    # ---------- defect injection ----------
    def _inject_defects(
        self,
        month: date,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, pd.DataFrame]:
        dirty_rate = self.cfg.dirty_rate
        bad_currency_codes = ["US", "??", "XXX"]

        # PO lines defects
        po_lines = datasets["po_lines"].copy()
        if not po_lines.empty:
            idx = po_lines.sample(frac=min(dirty_rate * 0.30, 0.03), random_state=self.cfg.seed + month.month).index
            po_lines.loc[idx, "category_id"] = None
            idx2 = po_lines.sample(frac=min(dirty_rate * 0.10, 0.01), random_state=self.cfg.seed + 100 + month.month).index
            po_lines.loc[idx2, "unit_price"] = po_lines.loc[idx2, "unit_price"].astype(float) * -1
            idx3 = po_lines.sample(frac=min(dirty_rate * 0.10, 0.01), random_state=self.cfg.seed + 200 + month.month).index
            po_lines.loc[idx3, "line_amount"] = 0
            datasets["po_lines"] = po_lines

        # Receipts defects
        receipts = datasets["receipts"].copy()
        if not receipts.empty:
            idx = receipts.sample(frac=min(dirty_rate * 0.15, 0.015), random_state=self.cfg.seed + 300 + month.month).index
            if len(idx) > 0:
                receipts.loc[idx, "receipt_date"] = (month - timedelta(days=self.rng.randint(1, 20))).isoformat()
            datasets["receipts"] = receipts

        # Invoice defects
        invoices = datasets["invoices"].copy()
        if not invoices.empty:
            idx = invoices.sample(frac=min(dirty_rate * 0.15, 0.015), random_state=self.cfg.seed + 400 + month.month).index
            invoices.loc[idx, "supplier_id"] = None
            idx2 = invoices.sample(frac=min(dirty_rate * 0.10, 0.01), random_state=self.cfg.seed + 500 + month.month).index
            invoices.loc[idx2, "invoice_amount"] = invoices.loc[idx2, "invoice_amount"].astype(float) * -1
            idx3 = invoices.sample(frac=min(dirty_rate * 0.10, 0.01), random_state=self.cfg.seed + 600 + month.month).index
            invoices.loc[idx3, "currency_code"] = [self.rng.choice(bad_currency_codes) for _ in range(len(idx3))]
            # Duplicate a small sample of invoice IDs
            dup_sample = invoices.sample(frac=min(dirty_rate * 0.05, 0.005), random_state=self.cfg.seed + 700 + month.month)
            if not dup_sample.empty:
                duplicated = dup_sample.copy()
                invoices = pd.concat([invoices, duplicated], ignore_index=True)
            datasets["invoices"] = invoices

        # Purchase order defects
        pos = datasets["purchase_orders"].copy()
        if not pos.empty:
            idx = pos.sample(frac=min(dirty_rate * 0.05, 0.005), random_state=self.cfg.seed + 800 + month.month).index
            pos.loc[idx, "status"] = "APPROVD"  # intentional typo for quality checks
            datasets["purchase_orders"] = pos

        return datasets

    # ---------- outputs ----------
    def _write_monthly_outputs(self, monthly_outputs: Dict[str, Dict[str, pd.DataFrame]]) -> None:
        base = self.cfg.output_dir / "raw" / "procurement"
        for month_label, datasets in monthly_outputs.items():
            for domain, df in datasets.items():
                write_csv(df, base / domain / f"{domain}_{month_label}.csv")

    def _write_documentation(self, monthly_outputs: Dict[str, Dict[str, pd.DataFrame]]) -> None:
        doc_dir = self.cfg.output_dir / "documentation"
        ensure_dir(doc_dir)

        assumptions = {
            "generator_profile": self.cfg.profile,
            "seed": self.cfg.seed,
            "start_date": self.cfg.start_date.isoformat(),
            "months": self.cfg.months,
            "suppliers": self.cfg.suppliers,
            "plants": self.cfg.plants,
            "categories": self.cfg.categories,
            "target_pos": self.cfg.target_pos,
            "dirty_rate": self.cfg.dirty_rate,
            "currency_mode": self.cfg.currency_mode,
            "business_stories": {
                "suppliers": self.story_suppliers,
                "plants": self.story_plants,
                "categories": self.story_categories,
            },
            "intentional_defects": [
                "Missing category_id on some PO lines",
                "Negative unit_price on a small subset of PO lines",
                "Receipt dates before expected month on a small subset of rows",
                "Missing supplier_id on some invoices",
                "Negative invoice_amount on a small subset",
                "Bad currency codes on some invoices",
                "Duplicate invoice IDs via duplicated rows",
                "Misspelled PO status APPPROVD/APPROVD-like dirty status",
            ],
            "recommended_kpis": [
                "Total Spend",
                "Spend by Supplier",
                "Spend by Category",
                "On-Time Delivery %",
                "Average PO Cycle Time",
                "Invoice Match %",
                "Rejected Quantity %",
                "Budget Variance %",
            ],
        }
        (doc_dir / "test_data_business_assumptions.json").write_text(json.dumps(assumptions, indent=2))

        data_dictionary = self._build_data_dictionary(monthly_outputs)
        write_csv(pd.DataFrame(data_dictionary), doc_dir / "data_dictionary.csv")

        summary_rows: List[Dict[str, Any]] = []
        for month_label, datasets in monthly_outputs.items():
            for domain, df in datasets.items():
                summary_rows.append({
                    "month": month_label,
                    "dataset": domain,
                    "row_count": len(df),
                    "file_path": f"raw/procurement/{domain}/{domain}_{month_label}.csv",
                })
        write_csv(pd.DataFrame(summary_rows), doc_dir / "dataset_summary.csv")

        readme = self._build_readme_text(summary_rows)
        (doc_dir / "README.txt").write_text(readme)

    def _build_data_dictionary(self, monthly_outputs: Dict[str, Dict[str, pd.DataFrame]]) -> List[Dict[str, str]]:
        sample_map: Dict[str, pd.DataFrame] = {
            "categories": self.categories_df,
            "plants": self.plants_df,
            "suppliers": self.suppliers_df,
            "supplier_contacts": self.supplier_contacts_df,
            "items": self.items_df,
            "budgets": self.budgets_df,
            "supplier_history": self.supplier_history_df,
        }
        sample_map.update(next(iter(monthly_outputs.values())))

        desc = {
            "purchase_orders": "PO header data for procurement lifecycle analytics",
            "po_lines": "PO line detail used for spend and category analytics",
            "receipts": "Goods receipt events for on-time and fill-rate KPIs",
            "invoices": "Supplier invoice data for 2-way/3-way match analytics",
            "quality_events": "Defect and quality incidents tied to receipts",
            "suppliers": "Supplier master with tier, risk, and performance profile",
            "supplier_contacts": "Supplier contact records",
            "plants": "Plant / distribution center master",
            "categories": "Procurement category master",
            "items": "Item master mapped to categories",
            "budgets": "Monthly plant/category budget allocation",
            "supplier_history": "Synthetic history events for SCD-style exercises",
        }
        rows: List[Dict[str, str]] = []
        for dataset, df in sample_map.items():
            for col in df.columns:
                rows.append({
                    "dataset": dataset,
                    "column_name": col,
                    "pandas_dtype": str(df[col].dtype),
                    "description": desc.get(dataset, dataset),
                })
        return rows

    def _build_readme_text(self, summary_rows: List[Dict[str, Any]]) -> str:
        lines = [
            "Azure Procurement Synthetic Dataset",
            "=================================",
            "",
            f"Generated on: {datetime.utcnow().isoformat()} UTC",
            f"Seed: {self.cfg.seed}",
            f"Date range: {self.cfg.start_date.isoformat()} for {self.cfg.months} months",
            "",
            "Top-level structure:",
            "  reference/              -> master/reference files",
            "  raw/procurement/...     -> monthly CSV drops by domain",
            "  documentation/          -> assumptions, summaries, dictionary",
            "",
            "Suggested Azure learning path:",
            "  1. Upload raw/procurement into ADLS Gen2",
            "  2. Use ADF to parameterize monthly ingestion",
            "  3. Use Databricks to build bronze/silver/gold Delta tables",
            "  4. Connect Power BI to curated gold tables",
            "",
            "Dataset summary:",
        ]
        for row in summary_rows[:40]:
            lines.append(f"  - {row['month']} | {row['dataset']} | rows={row['row_count']} | {row['file_path']}")
        lines.extend([
            "",
            "Notes:",
            "  - Some rows are intentionally dirty to support data quality exercises.",
            "  - Supplier and plant story patterns were inserted to make dashboards meaningful.",
        ])
        return "\n".join(lines)


# ------------------------------
# CLI
# ------------------------------

def parse_args() -> GeneratorConfig:
    parser = argparse.ArgumentParser(description="Generate synthetic procurement analytics data.")
    parser.add_argument("--output-dir", required=True, help="Output folder for generated files")
    parser.add_argument("--start-date", default="2024-01-01", help="Start date in YYYY-MM-DD")
    parser.add_argument("--months", type=int, default=24, help="Number of months to generate")
    parser.add_argument("--suppliers", type=int, default=200, help="Number of suppliers")
    parser.add_argument("--plants", type=int, default=20, help="Number of plants")
    parser.add_argument("--categories", type=int, default=25, help="Number of categories")
    parser.add_argument("--target-pos", type=int, default=20000, help="Target number of PO headers")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    parser.add_argument("--dirty-rate", type=float, default=0.10, help="Overall bad-data injection rate")
    parser.add_argument("--currency-mode", choices=["single", "multi"], default="single")
    parser.add_argument("--profile", choices=["small", "poc", "stress"], default="poc")
    args = parser.parse_args()

    try:
        start_date = date.fromisoformat(args.start_date)
    except ValueError as exc:
        raise SystemExit("--start-date must be YYYY-MM-DD") from exc

    return GeneratorConfig(
        output_dir=Path(args.output_dir),
        start_date=start_date,
        months=args.months,
        suppliers=args.suppliers,
        plants=args.plants,
        categories=args.categories,
        target_pos=args.target_pos,
        seed=args.seed,
        dirty_rate=args.dirty_rate,
        currency_mode=args.currency_mode,
        profile=args.profile,
    )


def main() -> None:
    cfg = parse_args()
    generator = ProcurementDataGenerator(cfg)
    generator.run()
    print(f"Synthetic data generated successfully in: {cfg.output_dir}")


if __name__ == "__main__":
    main()
