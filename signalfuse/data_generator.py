"""
SIGNALFUSE – Synthetic Demo Dataset Generator
Generates reproducible synthetic civic incident data for demonstration.
All data is clearly synthetic and does not represent real-world events.
"""
import csv
import random
from datetime import datetime, timedelta

random.seed(42)

LOCATIONS = [
    "Downtown Core", "Midtown East", "Midtown West", "North District",
    "South District", "East Side", "West Side", "Harbor Front",
    "Industrial Zone", "University Quarter", "Old Town", "New Town",
    "Green Park", "Central Market", "Tech Hub", "Riverside",
    "Airport District", "Shopping Complex", "Medical Zone", "Suburb North",
]

CATEGORIES = [
    "Road Damage", "Water Leak", "Power Outage", "Street Light",
    "Garbage Collection", "Noise Complaint", "Illegal Parking",
    "Graffiti", "Flooding", "Fire Hazard",
]

SUBCATEGORIES = {
    "Road Damage":       ["Pothole", "Cracked Surface", "Damaged Signage", "Broken Barrier"],
    "Water Leak":        ["Pipe Burst", "Sewage Overflow", "Hydrant Leak", "Drain Blockage"],
    "Power Outage":      ["Full Outage", "Flickering Lights", "Transformer Issue", "Cable Damage"],
    "Street Light":      ["Bulb Out", "Pole Damaged", "Wiring Issue", "Control Failure"],
    "Garbage Collection":["Missed Pickup", "Overflow Bin", "Illegal Dumping", "Recycling Error"],
    "Noise Complaint":   ["Construction", "Traffic", "Loud Music", "Industrial"],
    "Illegal Parking":   ["Double Parking", "No-Zone Parking", "Blocking Fire Lane", "Expired Meter"],
    "Graffiti":          ["Wall Graffiti", "Vehicle Graffiti", "Monument Graffiti", "Bridge Graffiti"],
    "Flooding":          ["Street Flooding", "Basement Flooding", "Storm Drain Overflow", "River Overflow"],
    "Fire Hazard":       ["Electrical Hazard", "Gas Leak", "Debris Fire", "Vegetation Fire"],
}

STATUS_CHOICES = ["Open", "In Progress", "Resolved", "Closed", "Escalated"]
STATUS_WEIGHTS = [0.30, 0.25, 0.30, 0.10, 0.05]

PRIORITY_CHOICES = ["Low", "Medium", "High", "Critical"]
PRIORITY_WEIGHTS = [0.35, 0.40, 0.20, 0.05]

# Coordinate bounding box (synthetic city "Urbanville")
LAT_BASE, LON_BASE = 28.60, 77.20   # inspired by a generic urban grid

LOCATION_COORDS = {
    loc: (
        round(LAT_BASE + random.uniform(-0.15, 0.15), 6),
        round(LON_BASE + random.uniform(-0.15, 0.15), 6),
    )
    for loc in LOCATIONS
}

# Inject anomalous hotspots for Downtown Core and Industrial Zone
LOCATION_COORDS["Downtown Core"]  = (round(LAT_BASE + 0.02, 6), round(LON_BASE + 0.01, 6))
LOCATION_COORDS["Industrial Zone"] = (round(LAT_BASE - 0.10, 6), round(LON_BASE + 0.12, 6))

# Location incident weight (higher = more incidents generated)
LOCATION_WEIGHTS = {
    "Downtown Core": 0.14, "Industrial Zone": 0.12, "Midtown East": 0.08,
    "Harbor Front": 0.07,  "Old Town": 0.07,        "Midtown West": 0.06,
    "South District": 0.05,"North District": 0.05,  "East Side": 0.04,
    "West Side": 0.04,     "University Quarter": 0.04,"Central Market": 0.04,
    "Riverside": 0.04,     "Green Park": 0.03,      "Tech Hub": 0.03,
    "New Town": 0.03,      "Airport District": 0.03,"Shopping Complex": 0.03,
    "Medical Zone": 0.03,  "Suburb North": 0.02,
}


def _weighted_choice(choices, weights):
    total = sum(weights)
    r = random.uniform(0, total)
    upto = 0
    for c, w in zip(choices, weights):
        upto += w
        if r <= upto:
            return c
    return choices[-1]


def generate_dataset(n_records: int = 3000, output_path: str = None) -> list:
    """Generate n_records synthetic civic incident records."""
    loc_list = list(LOCATION_WEIGHTS.keys())
    loc_wts  = list(LOCATION_WEIGHTS.values())

    start_date = datetime(2023, 1, 1)
    end_date   = datetime(2024, 12, 31)
    total_days = (end_date - start_date).days

    records = []
    for i in range(1, n_records + 1):
        loc      = _weighted_choice(loc_list, loc_wts)
        cat      = random.choice(CATEGORIES)
        subcat   = random.choice(SUBCATEGORIES[cat])
        status   = _weighted_choice(STATUS_CHOICES, STATUS_WEIGHTS)
        priority = _weighted_choice(PRIORITY_CHOICES, PRIORITY_WEIGHTS)
        lat, lon = LOCATION_COORDS[loc]

        # Add tiny noise to coords so dots don't perfectly overlap
        lat = round(lat + random.uniform(-0.005, 0.005), 6)
        lon = round(lon + random.uniform(-0.005, 0.005), 6)

        incident_date = start_date + timedelta(days=random.randint(0, total_days))
        # ~3% records have null dates (quality issue)
        date_str = incident_date.strftime("%Y-%m-%d") if random.random() > 0.03 else ""
        # ~2% records missing location
        loc_field = loc if random.random() > 0.02 else ""
        # ~1% records missing category
        cat_field = cat if random.random() > 0.01 else ""

        records.append({
            "incident_id":   f"INC-{i:05d}",
            "date":          date_str,
            "location":      loc_field,
            "category":      cat_field,
            "subcategory":   subcat,
            "status":        status,
            "priority":      priority,
            "latitude":      lat if random.random() > 0.05 else "",
            "longitude":     lon if random.random() > 0.05 else "",
            "description":   f"[SYNTHETIC] {subcat} incident reported at {loc}.",
            "reporter_id":   f"RPT-{random.randint(1000, 9999)}",
        })

    # Inject ~50 exact duplicates for quality testing
    duplicates = random.sample(records[:500], 50)
    records.extend(duplicates)

    if output_path:
        fieldnames = list(records[0].keys())
        with open(output_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(records)
        print(f"[DataGen] Wrote {len(records)} records to {output_path}")

    return records


if __name__ == "__main__":
    import os
    out = os.path.join(os.path.dirname(__file__), "..", "data", "sample_incidents.csv")
    generate_dataset(3000, out)
