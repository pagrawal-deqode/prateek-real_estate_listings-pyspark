
# Module 3 — DataFrames Core

## Project
Real Estate Listings Analytics

## Part A — DataFrame Basics

### Dataset
The main fact dataset is `data/raw/property_listings.csv`.

It contains property listing information such as:
- Listing and owner IDs
- Property category and listing type
- Sale price and rent amount
- Area, bedrooms and bathrooms
- City, state and pincode
- Listing status and listing date

### Explicit Schema Decisions

| Column | Spark Type | Reason |
|---|---|---|
| listing_id | IntegerType | Listing identifier |
| owner_id | IntegerType | Owner identifier |
| sale_price | DecimalType(14,2) | Monetary precision |
| rent_amount | DecimalType(12,2) | Monetary precision |
| area_sqft | DecimalType(10,2) | Fractional area values |
| pincode | StringType | Identifier, not a number |
| listed_at | TimestampType | Date and time operations |

Nullable fields are used for values that may be missing, including sale price, rent amount and pincode.

### Schema Comparison

The CSV was loaded using both:
- `inferSchema=True`
- An explicitly defined `StructType`

Both approaches were compared using schema inspection, row counts and execution timings.

An explicit schema provides predictable data types and avoids relying on schema inference in production pipelines.

### Derived Columns

| Column | Meaning |
|---|---|
| normalized_city | Standardized city capitalization |
| price_per_sqft | Sale price divided by area |
| rent_per_sqft | Monthly rent divided by area |
| property_size | SMALL, MEDIUM or LARGE based on area |

### Business Question

Which published residential properties are available for sale in Indore?

The DataFrame filters by:
- Normalized city = Indore
- Property category = RESIDENTIAL
- Listing type = SALE
- Listing status = PUBLISHED

The result is sorted by price per square foot.

## Part B — Aggregations and Joins

### Fact Dataset
`data/raw/property_listings.csv`

### Reference Dataset
`data/reference/property_categories.csv`

The reference dataset contains:
- RESIDENTIAL
- COMMERCIAL
- LAND

### Join Key

`property_category`

The reference dataset is checked for duplicate category keys before joining.

### Join Type Comparison

| Join Type | Expected Rows | Reason |
|---|---:|---|
| Inner | 5000 | Matching categories only |
| Left | 5000 | Preserve all property listings |
| Right | 5001 | Preserve all category references |
| Full Outer | 5001 | Preserve both datasets |

The LAND category is deliberately included in the reference dataset without a matching property listing to demonstrate unmatched reference records.

### Selected Join Type

A LEFT JOIN is used for the final enriched property dataset.

Reason: all property listings must remain in the analytical dataset even if a reference category is missing.

### Aggregation

Grouped by:
- Normalized city
- Property category
- Category label
- Listing type

Metrics:
- Total listings
- Average area
- Average sale price
- Average rent amount
- Minimum area
- Maximum area

The result is sorted by total listings descending and normalized city ascending.

### Join Validation

Before joining:
- Check that reference category keys are unique.

After joining:
- Compare the joined row count with the original fact row count.
- Compare distinct listing IDs with the original number of listings.
- Identify unmatched property and reference records.

### Join Performance

Joins may require a shuffle to redistribute records by join key.

The physical execution plan can be inspected using:

`explain("formatted")`

Important plan operations include Exchange, SortMergeJoin and BroadcastHashJoin.

## Key Learnings

- DataFrames provide named columns and an explicit schema.
- Explicit schemas improve predictability in production pipelines.
- Catalyst can optimize structured DataFrame expressions.
- GroupBy and agg can calculate multiple metrics together.
- Join type selection must reflect the business requirement.
- Duplicate reference keys can multiply fact rows.
- Row-count and unmatched-record checks help validate joins.
- Joins may require expensive shuffle operations.
