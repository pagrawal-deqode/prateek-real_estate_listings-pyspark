# Real Estate Listings Analytics using PySpark

## Project Overview

A distributed data processing project that analyzes
real estate listing information using Apache PySpark.

## Technology Stack

- Python
- Apache PySpark
- Java
- Faker / Python random module
- CSV

## Project Structure
```text
Real_Estate_Listings_PySpark/
├─ data/
│  ├─ processed/
│  └─ raw/
│     └─ property_listings.csv
├─ docs/
│  ├─ PROJECT_CHARTER.md
│  └─ SPARK_FUNDAMENTALS.md
├─ notebooks/
├─ scripts/
│  ├─ generate_data.py
│  └─ inspect_data.py
├─ .gitignore
├─ README.md
└─ requirement.txt
```

## Setup Instructions

1. Clone the repository.
2. Create a virtual environment.
3. Install dependencies.
4. Generate the dataset.
5. Execute the Spark application.

## Run the Project

Generate dataset:

python scripts/generate_data.py

Run Spark application:

python scripts/inspect_data.py

## Dataset

Initial dataset: 5,000 records.

Domain: Real Estate Listings.

## Module Progress

- [x] Module 1: Setup and Spark Fundamentals
- [ ] Module 2: RDDs
- [ ] Module 3: DataFrames Core
- [ ] Module 4: Spark SQL and Data Sources
- [ ] Module 5: Cleaning, UDFs and Window Functions
- [ ] Module 6: Execution Internals and Performance Basics
- [ ] Module 7: Performance Tuning
- [ ] Module 8: Structured Streaming
- [ ] Module 9: Deployment and Integration
- [ ] Module 10: Final Delivery