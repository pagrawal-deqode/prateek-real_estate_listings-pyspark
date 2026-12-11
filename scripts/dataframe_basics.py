from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dataframe_schemas import PROPERTY_SCHEMA

BASE_DIR = Path(__file__).resolve().parents[1]
DATA_FILE = BASE_DIR / "data" / "raw" / "property_listings.csv"

def create_spark_session():
    return (
        SparkSession.builder
        .appName("RealEstateListingsAnalytics")
        .master("local[*]")
        .config("spark.ui.port", 4040)
        .getOrCreate()
    )

def load_with_inferred_schema(spark):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .csv(str(DATA_FILE))
    )

def load_with_explicit_schema(spark):
    return (
        spark.read
        .option("header", True)
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .schema(PROPERTY_SCHEMA)
        .csv(str(DATA_FILE))
    )

def compare_schema_loading(spark):
    print("\n========== SCHEMA COMPARISON ==========")

    start = perf_counter()
    inferred_df = load_with_inferred_schema(spark)
    inferred_count = inferred_df.count()
    inferred_time = perf_counter() - start

    start = perf_counter()
    explicit_df = load_with_explicit_schema(spark)
    explicit_count = explicit_df.count()
    explicit_time = perf_counter() - start

    print("\nInferred schema:")
    inferred_df.printSchema()

    print("\nExplicit schema:")
    explicit_df.printSchema()

    print(f"\nInferred schema row count: {inferred_count}")
    print(f"Explicit schema row count: {explicit_count}")

    print(f"Inferred schema execution time: {inferred_time:.4f} seconds")
    print(f"Explicit schema execution time: {explicit_time:.4f} seconds")

    return explicit_df

def inspect_dataframe(df):
    print("\n========== DATAFRAME INSPECTION ==========")

    print("\nFirst 5 records:")
    df.show(5, truncate=False)

    print("\nSchema:")
    df.printSchema()

    print("\nDescriptive statistics:")
    df.describe(
        "sale_price",
        "rent_amount",
        "area_sqft",
        "bedrooms",
        "bathrooms"
    ).show()

def create_derived_columns(df):
    print("\n========== DERIVED COLUMNS ==========")

    df = (
        df
        # Normalize city capitalization and whitespace.
        .withColumn(
            "normalized_city",
            F.initcap(F.trim(F.col("city")))
        )

        # Calculate sale price per square foot.
        .withColumn(
            "price_per_sqft",
            F.when(
                (F.col("listing_type") == "SALE")
                & (F.col("sale_price").isNotNull())
                & (F.col("area_sqft") > 0),
                F.round(
                    F.col("sale_price") / F.col("area_sqft"),
                    2
                )
            ).otherwise(F.lit(None).cast("decimal(14,2)"))
        )

        # Calculate monthly rent per square foot.
        .withColumn(
            "rent_per_sqft",
            F.when(
                (F.col("listing_type") == "RENT")
                & (F.col("rent_amount").isNotNull())
                & (F.col("area_sqft") > 0),
                F.round(
                    F.col("rent_amount") / F.col("area_sqft"),
                    2
                )
            ).otherwise(F.lit(None).cast("decimal(12,2)"))
        )

        # Categorize properties by area.
        .withColumn(
            "property_size",
            F.when(F.col("area_sqft") < 1000, "SMALL")
            .when(F.col("area_sqft") < 2500, "MEDIUM")
            .otherwise("LARGE")
        )
    )

    return df

def answer_business_question(df):
    print("\n========== BUSINESS QUESTION ==========")

    print(
        "Question: Which published residential properties are available for sale in Indore?"
    )

    result_df = (
        df
        .filter(
            (F.col("normalized_city") == "Indore")
            & (F.col("property_category") == "RESIDENTIAL")
            & (F.col("listing_type") == "SALE")
            & (F.col("listing_status") == "PUBLISHED")
        )
        .select(
            F.col("listing_id").alias("property_id"),
            "title",
            "normalized_city",
            "sale_price",
            "area_sqft",
            "price_per_sqft",
            "property_size"
        )
        .drop("title")
        .orderBy(F.col("price_per_sqft").asc())
    )

    result_df.show(20, truncate=False)

    return result_df

def main():
    spark = create_spark_session()

    try:
        print("Starting Real Estate DataFrame Basics...")

        # Compare inferred and explicit schema loading.
        df = compare_schema_loading(spark)

        # Inspect the source dataset.
        inspect_dataframe(df)

        # Add business-related derived columns.
        transformed_df = create_derived_columns(df)

        print("\nTransformed DataFrame:")
        transformed_df.select(
            "listing_id",
            "city",
            "normalized_city",
            "listing_type",
            "sale_price",
            "rent_amount",
            "area_sqft",
            "price_per_sqft",
            "rent_per_sqft",
            "property_size"
        ).show(10, truncate=False)

        # Answer a business question.
        result_df = answer_business_question(transformed_df)

        print(f"\nMatching properties: {result_df.count()}")

        print("\nModule 3 Part A completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()