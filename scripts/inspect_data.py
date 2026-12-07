from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def main():
    # 1. Create SparkSession
    spark = (
        SparkSession.builder
        .appName("RealEstateListingsAnalytics")
        .master("local[*]")
        .config("spark.ui.port", 4040)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("Spark Version:", spark.version)

    # 2. Read CSV dataset
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv("data/raw/property_listings.csv")
    )

    # 3. Inspect schema
    print("\nDataset Schema:")
    df.printSchema()

    # 4. Display first 5 records
    print("\nFirst 5 Property Listings:")
    df.show(5, truncate=False)

    # 5. Apply transformations (lazy)
    filtered_df = df.filter(
        col("city") == "Indore"
    )

    selected_df = filtered_df.select(
        "listing_id",
        "title",
        "city",
        "sale_price",
        "rent_amount"
    )

    print("\nExecution Plan:")
    selected_df.explain()

    # 6. Trigger an action
    print("\nIndore Property Listings:")
    selected_df.show(10, truncate=False)

    # 7. Another action
    print("\nTotal Property Listings:", df.count())

    # Keep application alive to inspect Spark UI
    input("\nOpen http://localhost:4040 in your browser.")
    input("Press Enter to stop Spark...")

    spark.stop()

if __name__ == "__main__":
    main()
