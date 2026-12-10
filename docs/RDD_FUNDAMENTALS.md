
# Module 2 — RDD Fundamentals

## 1. What is an RDD?

RDD stands for Resilient Distributed Dataset. It is an
immutable collection of objects distributed across partitions
for parallel processing.

## 2. Creating RDDs

### parallelize()

Creates an RDD from a Python collection.

### textFile()

Reads a text file and creates an RDD from its lines.

## 3. Transformations

- map(): Applies a function to every element.
- filter(): Keeps elements matching a condition.
- flatMap(): Converts each input into zero or more outputs.
- reduceByKey(): Aggregates values having the same key.

Transformations are lazy and create new RDDs.

## 4. Actions

- collect(): Returns all elements to the driver.
- count(): Returns the number of elements.
- take(n): Returns the first n elements.
- reduce(): Combines elements into one result.
- first(): Returns the first element.

Actions trigger execution.

## 5. RDD Lineage and Resilience

Lineage stores the sequence of transformations used to
create an RDD. Spark can use lineage to recompute lost
partitions when failures occur.

## 6. Real Estate RDD Pipeline

The project reads property event records from a text file.

It filters published residential properties, extracts
description words, converts words into key-value pairs,
and uses reduceByKey() to calculate keyword frequencies.

## 7. Why collect() Should Be Avoided on Large RDDs

collect() transfers every record to the driver. If the
RDD is large, it can consume all driver memory and cause
an out-of-memory error.

For large datasets, bounded actions such as take(n) or
distributed aggregations are safer.

## 8. Caching and Persistence

Caching stores computed RDD data so that it can be reused
without recomputing the entire transformation pipeline.

Methods:
- cache()
- persist()
- unpersist()

Storage levels:
- MEMORY_ONLY: Stores partitions in memory.
- MEMORY_AND_DISK: Stores partitions in memory and uses disk
  when required.
- DISK_ONLY: Stores partitions on disk.

In this project, MEMORY_AND_DISK was used for the valid
property records because the RDD is reused.

## 9. Partitions

A partition is a logical division of an RDD that Spark
can process independently.

Methods:
- getNumPartitions()
- repartition()
- coalesce()

repartition() changes the partition count and generally
involves a shuffle.

coalesce() is commonly used to reduce partitions with
less data movement.

## 10. Broadcast Variables

A broadcast variable distributes read-only data efficiently
to executors.

In this project, a category lookup dictionary was broadcast
to convert RESIDENTIAL into Residential and COMMERCIAL into Commercial.

## 11. Accumulators

An accumulator allows executors to add values to a shared
counter that can be read from the driver.

In this project, an accumulator counts malformed property
records during processing.

The generated dataset contains three malformed records.

## 12. Real Estate Project Implementation

### Part A — Keyword Frequency Analysis

The project reads property event records using textFile().

It filters published residential properties, extracts
description words using flatMap(), creates word-count pairs
using map(), and calculates their frequencies using
reduceByKey().

### Part B — Caching

The valid property RDD is persisted using
MEMORY_AND_DISK because it is reused for multiple operations.

A separate derived RDD is tested with and without cache()
to compare repeated processing.

### Part B — Partitioning

The project checks the original partition count, uses
repartition(8), and then uses coalesce(4).

### Part B — Broadcast Lookup

A broadcast dictionary maps property category codes
to their readable category names.

### Part B — Invalid Record Counter

An accumulator counts invalid property records.

The count is checked against the deliberately malformed
records in the generated input file.

## 13. Performance Observations

Record the actual output from your caching experiment:

| Measurement | Observed time |
|---|---|
| Without caching | 0.1859 seconds |
| Cache materialization | 0.1674 seconds |
| Cached reuse | 0.172 seconds |

Record the partition counts from your execution:

| Measurement | Observed partitions |
|---|---|
| Original RDD | 2 |
| After repartition(8) | 8 |
| After coalesce(4) | 4 |

## 14. Design Decisions

1. RDDs were used because this module focuses on understanding
   distributed processing at the RDD level.

2. flatMap() was used to extract individual words from property
   descriptions.

3. reduceByKey() was used to calculate keyword frequencies.

4. The valid property RDD was persisted because multiple
   operations reuse it.

5. A broadcast variable was used for the small property
   category lookup.

6. An accumulator was used to count malformed records.

7. take() was used to retrieve small samples instead of
   collecting large RDDs.

8. Only small aggregated results were collected on the driver.
