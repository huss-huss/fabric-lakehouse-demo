"""Synthetic source data for a health-services NGO network.

Three source extracts, written as CSV the way partner systems would drop them in the landing zone:
  - member_associations.csv  : country programmes (reference data)
  - services.csv             : service catalogue (reference data)
  - service_delivery/*.csv   : monthly clinic reports, one file per month

All data is synthetic and aggregate (no client-level records, no PII). A small share of rows is
deliberately broken (nulls, bad codes, negative counts, duplicates, late-arriving corrections) so the
data-quality layer has real work to do.
"""

from __future__ import annotations

import csv
import random
from datetime import date
from pathlib import Path

MEMBER_ASSOCIATIONS = [
    # code, name, country, iso3, region
    ("MA-ETH", "Ethiopia Programme", "Ethiopia", "ETH", "Africa"),
    ("MA-KEN", "Kenya Programme", "Kenya", "KEN", "Africa"),
    ("MA-NGA", "Nigeria Programme", "Nigeria", "NGA", "Africa"),
    ("MA-UGA", "Uganda Programme", "Uganda", "UGA", "Africa"),
    ("MA-IND", "India Programme", "India", "IND", "South Asia"),
    ("MA-NPL", "Nepal Programme", "Nepal", "NPL", "South Asia"),
    ("MA-BGD", "Bangladesh Programme", "Bangladesh", "BGD", "South Asia"),
    ("MA-COL", "Colombia Programme", "Colombia", "COL", "Americas"),
    ("MA-PER", "Peru Programme", "Peru", "PER", "Americas"),
    ("MA-PHL", "Philippines Programme", "Philippines", "PHL", "East & SE Asia"),
]

SERVICES = [
    # code, name, category, couple_years_protection factor (per service unit)
    ("SRV-CNS", "Contraceptive counselling", "Counselling", 0.0),
    ("SRV-IMP", "Contraceptive implant", "Contraception", 2.5),
    ("SRV-IUD", "IUD insertion", "Contraception", 4.6),
    ("SRV-INJ", "Injectable contraceptive", "Contraception", 0.25),
    ("SRV-PIL", "Oral contraceptive (cycle)", "Contraception", 0.067),
    ("SRV-HIV", "HIV testing", "HIV/STI", 0.0),
    ("SRV-STI", "STI treatment", "HIV/STI", 0.0),
    ("SRV-ANC", "Antenatal care visit", "Maternal health", 0.0),
]

AGE_GROUPS = ["10-14", "15-19", "20-24", "25+"]
CHANNELS = ["Static clinic", "Mobile outreach", "Community distributor"]


def _clinics() -> list[tuple[str, str]]:
    return [(f"{ma[0]}-C{n:02d}", ma[0]) for ma in MEMBER_ASSOCIATIONS for n in range(1, 5)]


def write_reference(landing: Path) -> None:
    landing.mkdir(parents=True, exist_ok=True)
    with open(landing / "member_associations.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["ma_code", "ma_name", "country", "iso3", "region"])
        w.writerows(MEMBER_ASSOCIATIONS)
    with open(landing / "services.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["service_code", "service_name", "category", "cyp_factor"])
        w.writerows(SERVICES)


def write_month(landing: Path, year: int, month: int, rng: random.Random) -> int:
    out = landing / "service_delivery"
    out.mkdir(parents=True, exist_ok=True)
    rows: list[list] = []
    for clinic_code, ma_code in _clinics():
        for service_code, *_ in SERVICES:
            for age in AGE_GROUPS:
                if rng.random() < 0.35:  # not every clinic offers every service to every group
                    continue
                channel = rng.choice(CHANNELS)
                count = max(0, int(rng.gauss(40, 18)))
                rows.append(
                    [date(year, month, 1).isoformat(), ma_code, clinic_code, service_code, age,
                     channel, count, f"{date(year, month, 28).isoformat()}T18:00:00Z"]
                )

    # --- deliberate data-quality problems (~3% of rows) ---
    n = len(rows)
    for i in rng.sample(range(n), k=max(1, n // 100)):
        rows[i][3] = "SRV-XXX"  # unknown service code
    for i in rng.sample(range(n), k=max(1, n // 150)):
        rows[i][6] = -abs(rows[i][6]) - 1  # negative count
    for i in rng.sample(range(n), k=max(1, n // 200)):
        rows[i][2] = ""  # missing clinic
    for i in rng.sample(range(n), k=max(1, n // 200)):
        rows[i][4] = "unknown"  # bad age group
    dupes = [list(rows[i]) for i in rng.sample(range(n), k=max(1, n // 120))]
    rows.extend(dupes)  # exact duplicate submissions
    # late correction: same key re-submitted with a newer timestamp and different count
    for i in rng.sample(range(n), k=max(1, n // 100)):
        fix = list(rows[i])
        fix[6] = int(fix[6]) + rng.randint(1, 15) if int(fix[6]) >= 0 else 5
        fix[7] = f"{date(year, month, 28).isoformat()}T23:30:00Z"
        rows.append(fix)

    rng.shuffle(rows)
    path = out / f"service_delivery_{year}_{month:02d}.csv"
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["report_month", "ma_code", "clinic_code", "service_code", "age_group",
                    "channel", "clients_served", "submitted_at"])
        w.writerows(rows)
    return len(rows)


def generate(landing: str | Path, months: int = 12, start: tuple[int, int] = (2025, 1),
             seed: int = 42) -> int:
    landing = Path(landing)
    rng = random.Random(seed)
    write_reference(landing)
    total, (y, m) = 0, start
    for _ in range(months):
        total += write_month(landing, y, m, rng)
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return total
