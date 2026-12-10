from pyspark.sql import SparkSession
from pathlib import Path
from decimal import Decimal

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

    print("\n========== RDD CREATION ==========")

    # Create an RDD from a Python collection
    numbers = [10, 20, 30, 40, 50]
    numbers_rdd = sc.parallelize(numbers)

    print("Python collection RDD:", numbers_rdd.collect())

    print("\n========== TRANSFORMATIONS ==========")

    # map()
    squared_rdd = numbers_rdd.map(lambda x: x * x)
    print("Squared numbers:", squared_rdd.collect())

    # filter()
    even_rdd = numbers_rdd.filter(lambda x: x % 2 == 0)
    print("Even numbers:", even_rdd.collect())

    # flatMap()
    sentence_rdd = sc.parallelize([
        "Indore property for sale",
        "Bhopal property for rent"
    ])

    words_rdd = sentence_rdd.flatMap(
        lambda line: line.split()
    )

    print("Words:", words_rdd.collect())

    print("\n========== ACTIONS ==========")

    print("Count:", numbers_rdd.count())
    print("First:", numbers_rdd.first())
    print("Take 3:", numbers_rdd.take(3))

    total = numbers_rdd.reduce(lambda a, b: a + b)
    print("Reduce sum:", total)

    print("\n========== REAL ESTATE ANALYSIS ==========")

    # Create an RDD from a text file
    raw_rdd = sc.textFile(str(DATA_FILE))
    
    print("\nFirst five property events:")
    print(raw_rdd.take(5))

    # Each record contains:
    # listing_id|city|category|status|area_sqft|description

    def parse_property(line):
        fields = line.split("|")

        if len(fields) != 6:
            return None

        try:
            listing_id = int(fields[0])
            area_sqft = Decimal(fields[4])
        except:
            return None

        return (
            listing_id,
            fields[1],
            fields[2],
            fields[3],
            area_sqft,
            fields[5]
        )

    # Parse the records
    parsed_rdd = raw_rdd.map(parse_property)

    # Remove malformed records
    valid_rdd = parsed_rdd.filter(
        lambda record: record is not None
    )

    # Select published residential properties
    published_residential_rdd = valid_rdd.filter(
        lambda record:
        record[2] == "RESIDENTIAL" and record[3] == "PUBLISHED"
    )

    # Extract words from property descriptions
    words = published_residential_rdd.flatMap(
        lambda record: record[5].lower().split()
    )

    # Convert each word into (word, 1)
    word_pairs = words.map(
        lambda word: (word, 1)
    )

    # Count occurrences of each word
    word_counts = word_pairs.reduceByKey(
        lambda a, b: a + b
    )

    # Display only the top 10 keywords
    top_words = word_counts.sortBy(
        lambda item: (-item[1], item[0])
    ).take(10)

    print("\nTop 10 keywords in published residential listings:")

    for word, count in top_words:
        print(word, ":", count)

    print(
        "\nTotal property event records:",
        raw_rdd.count()
    )

    print(
        "Valid property records:",
        valid_rdd.count()
    )

    input("\nOpen http://localhost:4040 in your browser.")
    input("Press Enter to stop Spark...")
    
    spark.stop()

if __name__ == "__main__":
    main()