from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DecimalType,
    TimestampType
)

# Main property listings dataset schema
PROPERTY_SCHEMA = StructType([
    StructField("listing_id", IntegerType(), nullable=False),
    StructField("owner_id", IntegerType(), nullable=False),
    StructField("title", StringType(), nullable=False),
    StructField("property_category", StringType(), nullable=False),
    StructField("listing_type", StringType(), nullable=False),
    StructField("sale_price", DecimalType(14, 2), nullable=True),
    StructField("rent_amount", DecimalType(14, 2), nullable=True),
    StructField("area_sqft", DecimalType(10, 2), nullable=False),
    StructField("bedrooms", IntegerType(), nullable=False),
    StructField("bathrooms", IntegerType(), nullable=False),
    StructField("city", StringType(), nullable=False),
    StructField("state", StringType(), nullable=False),
    StructField("pincode", StringType(), nullable=False),
    StructField("listing_status", StringType(), nullable=False),
    StructField("listed_at", TimestampType(), nullable=False)
])

# Property category reference dataset schema
CATEGORY_SCHEMA = StructType([
    StructField("property_category", StringType(), nullable=False),
    StructField("category_label", StringType(), nullable=False),
    StructField("market_segment", StringType(), nullable=False)
])