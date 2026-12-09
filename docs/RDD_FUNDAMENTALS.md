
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
