from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dataframe_schemas import PROPERTY_SCHEMA, CATEGORY_SCHEMA


BASE_DIR = Path(__file__).resolve().parents[1]

PROPERTY_FILE = BASE_DIR / "data" / "raw" / "property_listings.csv"
CATEGORY_FILE = BASE_DIR / "data" / "reference" / "property_categories.csv"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("RealEstateDataFrameAnalytics")
        .master("local[*]")
        .getOrCreate()
    )


def load_property_dataframe(spark):
    return (
        spark.read
        .option("header", True)
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .schema(PROPERTY_SCHEMA)
        .csv(str(PROPERTY_FILE))
    )


def load_category_dataframe(spark):
    return (
        spark.read
        .option("header", True)
        .schema(CATEGORY_SCHEMA)
        .csv(str(CATEGORY_FILE))
    )


def inspect_reference_dataset(category_df):
    print("\n========== REFERENCE DATASET ==========")

    category_df.show(truncate=False)
    category_df.printSchema()

    duplicate_keys = (
        category_df
        .groupBy("property_category")
        .count()
        .filter(F.col("count") > 1)
    )

    duplicate_count = duplicate_keys.count()

    print(f"Duplicate category keys: {duplicate_count}")

    if duplicate_count > 0:
        duplicate_keys.show(truncate=False)
        raise ValueError(
            "Category reference dataset contains duplicate keys."
        )


def compare_join_types(property_df, category_df):
    print("\n========== JOIN TYPE COMPARISON ==========")

    fact_count = property_df.count()
    reference_count = category_df.count()

    print(f"Property records: {fact_count}")
    print(f"Category reference records: {reference_count}")

    # INNER JOIN: Only matching categories.
    inner_join = property_df.join(
        category_df,
        on="property_category",
        how="inner"
    )

    # LEFT JOIN: Preserve all property records.
    left_join = property_df.join(
        category_df,
        on="property_category",
        how="left"
    )

    # RIGHT JOIN: Preserve all category reference records.
    right_join = property_df.join(
        category_df,
        on="property_category",
        how="right"
    )

    # FULL OUTER JOIN: Preserve all records from both datasets.
    full_join = property_df.join(
        category_df,
        on="property_category",
        how="full_outer"
    )

    print("\nJoin row counts:")

    print(f"Inner join: {inner_join.count()}")
    print(f"Left join: {left_join.count()}")
    print(f"Right join: {right_join.count()}")
    print(f"Full outer join: {full_join.count()}")

    print("\nUnmatched reference records in RIGHT JOIN:")

    right_join.filter(
        F.col("listing_id").isNull()
    ).select(
        "property_category",
        "category_label",
        "market_segment"
    ).show(truncate=False)

    print("\nUnmatched records in FULL OUTER JOIN:")

    full_join.filter(
        F.col("listing_id").isNull()
    ).select(
        "property_category",
        "category_label",
        "market_segment"
    ).show(truncate=False)

    print("\nUnmatched property records in LEFT JOIN:")

    left_join.filter(
        F.col("category_label").isNull()
    ).select(
        "listing_id",
        "property_category"
    ).show(truncate=False)

    # Verify that the left join did not multiply property records.
    left_count = left_join.count()

    distinct_listing_count = (
        left_join
        .select("listing_id")
        .distinct()
        .count()
    )

    print(f"\nOriginal property count: {fact_count}")
    print(f"Left join row count: {left_count}")
    print(f"Distinct listing IDs after left join: {distinct_listing_count}")

    if left_count != fact_count:
        raise ValueError(
            "Left join changed the fact row count. "
            "Check for duplicate reference keys."
        )

    if distinct_listing_count != fact_count:
        raise ValueError(
            "Duplicate or missing listing IDs detected after joining."
        )

    return left_join


def create_enriched_dataframe(property_df, category_df):
    print("\n========== ENRICHED PROPERTY DATA ==========")

    normalized_property_df = property_df.withColumn(
        "normalized_city",
        F.initcap(F.trim(F.col("city")))
    )

    # LEFT JOIN preserves every property listing.
    enriched_df = normalized_property_df.join(
        category_df,
        on="property_category",
        how="left"
    )

    enriched_df.select(
        "listing_id",
        "normalized_city",
        "property_category",
        "category_label",
        "market_segment",
        "listing_type",
        "sale_price",
        "rent_amount",
        "area_sqft"
    ).show(10, truncate=False)

    return enriched_df


def identify_unmatched_records(property_df, category_df):
    print("\n========== UNMATCHED RECORD ANALYSIS ==========")

    # Property categories without a reference match.
    unmatched_properties = property_df.join(
        category_df,
        on="property_category",
        how="left_anti"
    )

    print("Properties with no matching category reference:")
    unmatched_properties.select(
        "listing_id",
        "property_category"
    ).show(truncate=False)

    print(f"Unmatched property count: {unmatched_properties.count()}")

    # Reference categories that have no property listing.
    unused_categories = category_df.join(
        property_df.select("property_category").distinct(),
        on="property_category",
        how="left_anti"
    )

    print("Reference categories without property listings:")
    unused_categories.show(truncate=False)

    print(f"Unused reference category count: {unused_categories.count()}")


def create_business_aggregations(enriched_df):
    print("\n========== BUSINESS AGGREGATIONS ==========")

    print(
        "Question: What is the property listing distribution "
        "and average property value by city, category and listing type?"
    )

    result_df = (
        enriched_df
        .groupBy(
            "normalized_city",
            "property_category",
            "category_label",
            "listing_type"
        )
        .agg(
            F.count("listing_id").alias("total_listings"),

            F.round(
                F.avg("area_sqft"),
                2
            ).alias("average_area_sqft"),

            F.round(
                F.avg("sale_price"),
                2
            ).alias("average_sale_price"),

            F.round(
                F.avg("rent_amount"),
                2
            ).alias("average_rent_amount"),

            F.min("area_sqft").alias("minimum_area_sqft"),

            F.max("area_sqft").alias("maximum_area_sqft")
        )
        .orderBy(
            F.col("total_listings").desc(),
            F.col("normalized_city").asc()
        )
    )

    result_df.show(100, truncate=False)

    return result_df


def main():
    spark = create_spark_session()

    try:
        print("Starting Real Estate DataFrame Analytics...")

        # Load fact and reference datasets.
        property_df = load_property_dataframe(spark)
        category_df = load_category_dataframe(spark)

        print(f"\nProperty records: {property_df.count()}")
        print(f"Category records: {category_df.count()}")

        # Ensure the reference join key is unique.
        inspect_reference_dataset(category_df)

        # Compare all four join types.
        compare_join_types(property_df, category_df)

        # Identify unmatched records.
        identify_unmatched_records(property_df, category_df)

        # Enrich property data using a left join.
        enriched_df = create_enriched_dataframe(
            property_df,
            category_df
        )

        # Calculate business aggregations.
        result_df = create_business_aggregations(enriched_df)

        print(f"\nNumber of aggregated groups: {result_df.count()}")

        print("\nModule 3 Part B completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
