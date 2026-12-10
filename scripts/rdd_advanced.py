import time
from decimal import Decimal, InvalidOperation
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark import StorageLevel

BASE_DIR = Path(__file__).resolve().parents[1]
DATA_FILE = BASE_DIR / "data" / "raw" / "property_events.txt"

def main():
    spark = (
        SparkSession.builder
        .appName("RealEstateListingsAnalytics")
        .master("local[*]")
        .config("spark.ui.port", 4040)
        .getOrCreate()
    )

    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    print("\n========== READ PROPERTY EVENTS ==========")

    raw_rdd = sc.textFile(str(DATA_FILE))

    # Accumulator for malformed records
    invalid_records = sc.accumulator(0)

    def parse_property(line):
        fields = line.split("|")

        if len(fields) != 6:
            invalid_records.add(1)
            return None

        try:
            listing_id = int(fields[0])
            area_sqft = Decimal(fields[4])
        except (ValueError, InvalidOperation):
            invalid_records.add(1)
            return None

        if listing_id <= 0 or area_sqft <= 0:
            invalid_records.add(1)
            return None

        return (
            listing_id,
            fields[1],
            fields[2],
            fields[3],
            area_sqft,
            fields[5]
        )

    # Parse records and cache the valid RDD
    valid_rdd = (
        raw_rdd.map(parse_property)
        .filter(lambda record: record is not None)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    # This action triggers processing and materializes the cache
    valid_count = valid_rdd.count()

    print("Valid property records:", valid_count)
    print("Malformed records:", invalid_records.value)

    print("\n========== BROADCAST VARIABLE ==========")

    category_lookup = {
        "RESIDENTIAL" : "Residential Property",
        "COMMERCIAL" : "Commercial Property"
    }

    broadcast_categories = sc.broadcast(category_lookup)

    # Enrich records using the broadcast lookup
    enriched_rdd = valid_rdd.map(
        lambda record: (
            record[0],
            record[1],
            broadcast_categories.value.get(
                record[1], "Unknown"
            ),
            record[3],
            record[4]      
        )
    )

    print("Sample enriched records:")
    for record in enriched_rdd.take(5):
        print(record)

    print("\n========== PARTITIONING ==========")
    print("Original partitions:", valid_rdd.getNumPartitions())

    repartitioned_rdd = valid_rdd.repartition(8)

    print("After repartition:", repartitioned_rdd.getNumPartitions())

    coalesced_rdd = repartitioned_rdd.coalesce(4)

    print("After coalesce:", coalesced_rdd.getNumPartitions())

    # Trigger the repartition operation
    print("Records after repartition:", coalesced_rdd.count())

    print("\n========== CACHING EXPERIMENT ==========")

    # Use area values as the RDD that will be reused
    area_rdd = valid_rdd.map(
        lambda record: record[4]
    )

    # Run the same operations without caching this RDD
    start_time = time.perf_counter()

    area_rdd.count()
    area_rdd.take(10)
    area_rdd.reduce(lambda a, b: a + b)

    without_cache_time = time.perf_counter() - start_time

    print(
        "Time without caching:",
        round(without_cache_time, 4),
        "seconds"
    )

    # Cache the RDD
    cached_area_rdd = area_rdd.cache()

    # First action computes and stores the cached RDD
    start_time = time.perf_counter()

    cached_area_rdd.count()

    cache_materialization_time = (
        time.perf_counter() - start_time
    )

    # Subsequent actions reuse the cached RDD
    start_time = time.perf_counter()

    cached_area_rdd.take(10)
    cached_area_rdd.reduce(lambda a, b: a + b)

    cached_reuse_time = time.perf_counter() - start_time

    print(
        "Cache materialization time:",
        round(cache_materialization_time, 4),
        "seconds"
    )

    print(
        "Cached reuse time:",
        round(cached_reuse_time, 4),
        "seconds"
    )

    print("\n========== ACCUMULATOR ==========")

    print(
        "Total malformed property records:",
        invalid_records.value
    )

    # Release cached data and broadcast data
    cached_area_rdd.unpersist()
    valid_rdd.unpersist()
    broadcast_categories.unpersist()

    input("\nOpen http://localhost:4040 in your browser.")
    input("Press Enter to stop Spark...")

    spark.stop()

if __name__ == "__main__":
    main()