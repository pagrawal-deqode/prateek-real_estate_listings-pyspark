import csv
import random
import argparse
from datetime import datetime, timedelta
from pathlib import Path

CITIES = {
    "Indore": ("Madhya Pradesh", "452001"),
    "Bhopal": ("Madhya Pradesh", "462001"),
    "Pune": ("Maharashtra", "411001"),
    "Mumbai": ("Maharashtra", "400001"),
    "Jaipur": ("Rajasthan", "302001"),
    "Delhi": ("Delhi", "110001"),
}

CATEGORIES = ["RESIDENTIAL", "COMMERCIAL"]
LISTING_TYPES = ["SALE", "RENT"]
STATUSES = ["PUBLISHED", "PENDING", "SOLD", "RENTED"]

FIELDS = [
    "listing_id",
    "owner_id",
    "title",
    "property_category",
    "listing_type",
    "sale_price",
    "rent_amount",
    "area_sqft",
    "bedrooms",
    "bathrooms",
    "city",
    "state",
    "pincode",
    "listing_status",
    "listed_at",
]


def generate_listings(row_count, output_path):
    random.seed(42)

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    start_date = datetime(2024, 1, 1)

    with output_path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=FIELDS)
        writer.writeheader()

        for listing_id in range(1, row_count + 1):
            city = random.choice(list(CITIES.keys()))
            state, pincode = CITIES[city]

            listing_type = random.choice(LISTING_TYPES)
            category = random.choice(CATEGORIES)

            sale_price = (
                round(random.uniform(1500000, 15000000), 2)
                if listing_type == "SALE"
                else None
            )

            rent_amount = (
                round(random.uniform(5000, 80000), 2)
                if listing_type == "RENT"
                else None
            )

            # Introduce realistic data quality issues.
            if listing_id % 100 == 0:
                city = city.lower()

            if listing_id % 150 == 0:
                rent_amount = None

            if listing_id % 200 == 0:
                pincode = None

            listed_at = start_date + timedelta(
                days=random.randint(0, 700)
            )

            writer.writerow({
                "listing_id": listing_id,
                "owner_id": random.randint(1, 1000),
                "title": f"{city} Property {listing_id}",
                "property_category": category,
                "listing_type": listing_type,
                "sale_price": sale_price,
                "rent_amount": rent_amount,
                "area_sqft": round(random.uniform(400, 5000), 2),
                "bedrooms": random.randint(1, 5),
                "bathrooms": random.randint(1, 4),
                "city": city,
                "state": state,
                "pincode": pincode,
                "listing_status": random.choice(STATUSES),
                "listed_at": listed_at.strftime("%Y-%m-%d %H:%M:%S"),
            })

    print(f"Generated {row_count} property listings.")
    print(f"Output: {output_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--rows",
        type=int,
        default=5000
    )

    parser.add_argument(
        "--output",
        default="data/raw/property_listings.csv"
    )

    args = parser.parse_args()

    generate_listings(args.rows, args.output)