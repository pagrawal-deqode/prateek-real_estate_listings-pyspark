# Project Charter — Real Estate Listings Analytics

## 1. Project Domain
Real Estate Listings

## 2. Business Objective
Analyze large volumes of real estate listing data
to understand property distribution, pricing,
rental trends, and listing availability.

## 3. Business Questions
- Which cities have the highest number of listings?
- What is the average sale price by city?
- Which property category is most popular?
- How many properties are available for sale and rent?
- Which cities have the highest rental prices?

## 4. Expected Data

Main dataset: property_listings

Expected columns:
- listing_id
- owner_id
- title
- property_category
- listing_type
- sale_price
- rent_amount
- area_sqft
- bedrooms
- bathrooms
- city
- state
- pincode
- listing_status
- listed_at

Initial dataset: 5,000 records.
Future target: Several hundred thousand or more.

## 5. Potential Data Quality Issues
- Missing property prices
- Duplicate listing records
- Inconsistent city names
- Invalid pincode formats
- Negative property areas
- Incorrect date formats
- Missing property categories

## 6. Open Questions
Should withdrawn, sold, and rented properties
be included when calculating historical
property pricing trends?