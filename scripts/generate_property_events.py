import csv
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[1]

INPUT_FILE = BASE_DIR / "data" / "raw" / "property_listings.csv"
OUTPUT_FILE = BASE_DIR / "data" / "raw" / "property_events.txt"


def generate_property_events():

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    with INPUT_FILE.open("r", newline="", encoding="utf-8") as csv_file:
        reader = csv.DictReader(csv_file)

        with OUTPUT_FILE.open("w", encoding="utf-8") as text_file:

            for row in reader:

                description = (
                    f"{row['title']} "
                    f"{row['property_category']} property "
                    f"in {row['city']} with "
                    f"{row['bedrooms']} bedrooms and "
                    f"{row['bathrooms']} bathrooms"
                )

                record = (
                    f"{row['listing_id']}|"
                    f"{row['city']}|"
                    f"{row['property_category']}|"
                    f"{row['listing_status']}|"
                    f"{row['area_sqft']}|"
                    f"{description}"
                )

                text_file.write(record + "\n")

            # Add three deliberately malformed records
            text_file.write("BAD|Indore|RESIDENTIAL|PUBLISHED|1200|invalid listing id\n")
            text_file.write("5001|Indore|RESIDENTIAL|PUBLISHED|not-a-number|invalid area\n")
            text_file.write("5002|Indore|RESIDENTIAL|PUBLISHED|1200\n")


    print("Property events generated successfully.")
    print(f"Output: {OUTPUT_FILE}")


if __name__ == "__main__":
    generate_property_events()
