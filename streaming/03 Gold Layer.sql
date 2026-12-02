-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 Gold Layer – Boston tourism star schema
-- MAGIC Part of `airbnb_streaming_pipeline` (runs after bronze/silver). Writes materialized views to `${catalog}.gold`.
-- MAGIC
-- MAGIC | Table | Grain | Purpose |
-- MAGIC |---|---|---|
-- MAGIC | `dim_date` | 1 row per day | Calendar attributes, Boston season and major events |
-- MAGIC | `dim_neighbourhood` | 1 row per neighbourhood | Name, centroid, distance to Boston Common |
-- MAGIC | `dim_listing` | 1 row per listing | Property, host and licence attributes (SCD 1) |
-- MAGIC | `fact_daily_performance` | listing × day (forward 365-day calendar) | Availability, estimated bookings and revenue |
-- MAGIC | `fact_reviews` | review × listing | Review volume (proxy for stays) since 2009 |
-- MAGIC | `fact_listing_performance` | listing × scrape date | Price, occupancy, revenue (L365D) and ratings |
-- MAGIC | `investment_scorecard` | 1 row per eligible listing | Ranked investment candidates |
-- MAGIC
-- MAGIC **Estimates:** the calendar only says available / unavailable. `is_booked` = unavailable (booked **or** host-blocked),
-- MAGIC `nightly_price` is the listing's current price, so `est_revenue` is an upper-bound estimate.

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.dim_date
COMMENT 'Gold: date dimension covering all review and calendar dates, with Boston season and major events'
AS WITH bounds AS (
  SELECT
    least((SELECT min(review_date) FROM ${catalog}.silver.reviews),
          (SELECT min(calendar_date) FROM ${catalog}.silver.calendar)) AS start_date,
    greatest((SELECT max(review_date) FROM ${catalog}.silver.reviews),
             (SELECT max(calendar_date) FROM ${catalog}.silver.calendar)) AS end_date
),
days AS (
  SELECT explode(sequence(start_date, end_date, INTERVAL 1 DAY)) AS full_date FROM bounds
)
SELECT
  CAST(date_format(full_date, 'yyyyMMdd') AS INT) AS date_key,
  full_date,
  year(full_date) AS year,
  quarter(full_date) AS quarter,
  month(full_date) AS month,
  date_format(full_date, 'MMM') AS month_name,
  dayofweek(full_date) AS day_of_week,
  date_format(full_date, 'EEE') AS day_name,
  dayofweek(full_date) IN (1, 7) AS is_weekend,
  CASE
    WHEN month(full_date) IN (12, 1, 2) THEN 'Winter'
    WHEN month(full_date) IN (3, 4, 5) THEN 'Spring'
    WHEN month(full_date) IN (6, 7, 8) THEN 'Summer'
    ELSE 'Fall'
  END AS boston_season,
  CASE
    WHEN month(full_date) = 3 AND day(full_date) = 17 THEN 'St. Patrick''s Day'
    WHEN month(full_date) = 4 AND dayofweek(full_date) = 2 AND day(full_date) BETWEEN 15 AND 21 THEN 'Boston Marathon'
    WHEN month(full_date) = 5 AND day(full_date) BETWEEN 15 AND 31 THEN 'College Commencement'
    WHEN month(full_date) = 7 AND day(full_date) BETWEEN 1 AND 4 THEN 'Harborfest / July 4th'
    WHEN month(full_date) = 9 AND day(full_date) BETWEEN 1 AND 7 THEN 'Student Move-in'
    WHEN month(full_date) = 10 AND ((dayofweek(full_date) = 7 AND day(full_date) BETWEEN 18 AND 24)
                                 OR (dayofweek(full_date) = 1 AND day(full_date) BETWEEN 19 AND 25)) THEN 'Head of the Charles Regatta'
    WHEN month(full_date) = 12 AND day(full_date) = 31 THEN 'First Night'
  END AS major_event
FROM days;

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.dim_neighbourhood
COMMENT 'Gold: neighbourhood dimension with listing centroid and distance to Boston Common'
AS WITH n AS (
  SELECT
    xxhash64(nb.neighbourhood) AS neighbourhood_key,
    nb.neighbourhood AS neighbourhood_name,
    nb.neighbourhood_group,
    avg(l.latitude) AS centroid_lat,
    avg(l.longitude) AS centroid_lon,
    count(l.listing_id) AS listing_count
  FROM ${catalog}.silver.neighbourhoods nb
  LEFT JOIN ${catalog}.silver.listings l ON l.neighbourhood_cleansed = nb.neighbourhood
  GROUP BY ALL
)
SELECT
  neighbourhood_key,
  neighbourhood_name,
  neighbourhood_group,
  round(centroid_lat, 5) AS centroid_lat,
  round(centroid_lon, 5) AS centroid_lon,
  round(2 * 6371 * asin(sqrt(
    pow(sin(radians(centroid_lat - 42.3551) / 2), 2) +
    cos(radians(42.3551)) * cos(radians(centroid_lat)) * pow(sin(radians(centroid_lon + 71.0656) / 2), 2)
  )), 2) AS km_to_boston_common,
  listing_count
FROM n;

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.dim_listing
COMMENT 'Gold: listing dimension (property, host, licence) – current values (SCD 1)'
AS SELECT
  listing_id AS listing_key,
  name AS listing_name,
  listing_url,
  picture_url,
  xxhash64(neighbourhood_cleansed) AS neighbourhood_key,
  property_type,
  room_type,
  accommodates,
  bedrooms,
  beds,
  bathrooms,
  latitude,
  longitude,
  host_id,
  host_name,
  host_since,
  coalesce(host_is_superhost, false) AS host_is_superhost,
  calculated_host_listings_count AS host_listing_count,
  license,
  CASE
    WHEN license LIKE 'STR-%' THEN 'Licensed'
    WHEN lower(license) LIKE 'exempt%' THEN 'Exempt'
    WHEN license IS NULL THEN 'None'
    ELSE 'Other'
  END AS license_status,
  coalesce(minimum_nights >= 28, false) AS is_long_term_only,
  instant_bookable,
  first_review
FROM ${catalog}.silver.listings;

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.fact_daily_performance
COMMENT 'Gold: listing x day for the forward 365-day calendar. is_booked = unavailable (booked or host-blocked); est_revenue is an upper-bound estimate using the current listing price'
AS SELECT
  CAST(date_format(c.calendar_date, 'yyyyMMdd') AS INT) AS date_key,
  c.listing_id AS listing_key,
  xxhash64(l.neighbourhood_cleansed) AS neighbourhood_key,
  c.available AS is_available,
  NOT c.available AS is_booked,
  l.price AS nightly_price,
  CASE WHEN NOT c.available THEN l.price END AS est_revenue,
  c.minimum_nights AS min_nights,
  c.maximum_nights AS max_nights
FROM ${catalog}.silver.calendar c
JOIN ${catalog}.silver.listings l ON l.listing_id = c.listing_id;

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.fact_reviews
COMMENT 'Gold: one row per review per listing; review volume is the standard proxy for completed stays'
AS SELECT
  r.review_id,
  CAST(date_format(r.review_date, 'yyyyMMdd') AS INT) AS date_key,
  r.listing_id AS listing_key,
  xxhash64(l.neighbourhood_cleansed) AS neighbourhood_key,
  r.reviewer_id,
  length(r.comments) AS review_length
FROM ${catalog}.silver.reviews r
JOIN ${catalog}.silver.listings l ON l.listing_id = r.listing_id;

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.fact_listing_performance
COMMENT 'Gold: listing x scrape date – price, trailing-12-month occupancy/revenue and ratings'
AS SELECT
  CAST(date_format(last_scraped, 'yyyyMMdd') AS INT) AS snapshot_date_key,
  listing_id AS listing_key,
  xxhash64(neighbourhood_cleansed) AS neighbourhood_key,
  price AS nightly_price,
  availability_30,
  availability_365,
  estimated_occupancy_l365d,
  round(estimated_occupancy_l365d / 365, 3) AS occupancy_rate_l365d,
  estimated_revenue_l365d,
  number_of_reviews,
  number_of_reviews_ltm,
  reviews_per_month,
  review_scores_rating,
  review_scores_cleanliness,
  review_scores_location,
  review_scores_value
FROM ${catalog}.silver.listings;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Investment scorecard
-- MAGIC Eligible: entire home/apt, Boston STR licence, not 28+ night only, ≥10 reviews in the last 12 months, rating ≥ 4.8,
-- MAGIC host with ≤ 10 listings (excludes managed apartment blocks that would not be sold as a single property).
-- MAGIC
-- MAGIC Score (0–100) = weighted percentile rank: revenue 35%, occupancy 20%, revenue per bedroom 15%, demand (reviews LTM) 15%, rating 15%.

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.investment_scorecard
COMMENT 'Gold: ranked investment candidates (weighted percentile score of revenue, occupancy, revenue/bedroom, demand, rating)'
AS WITH base AS (
  SELECT
    d.listing_key, d.listing_name, d.listing_url, n.neighbourhood_name, d.property_type, d.room_type,
    d.bedrooms, d.accommodates, d.host_is_superhost, d.host_listing_count, d.license, d.latitude, d.longitude,
    f.nightly_price, f.estimated_revenue_l365d, f.occupancy_rate_l365d, f.review_scores_rating,
    f.review_scores_location, f.number_of_reviews_ltm,
    round(f.estimated_revenue_l365d / greatest(coalesce(d.bedrooms, 1), 1), 0) AS revenue_per_bedroom
  FROM ${catalog}.gold.fact_listing_performance f
  JOIN ${catalog}.gold.dim_listing d ON d.listing_key = f.listing_key
  JOIN ${catalog}.gold.dim_neighbourhood n ON n.neighbourhood_key = d.neighbourhood_key
  WHERE d.room_type = 'Entire home/apt'
    AND d.license_status = 'Licensed'
    AND NOT d.is_long_term_only
    AND d.host_listing_count <= 10
    AND f.number_of_reviews_ltm >= 10
    AND f.review_scores_rating >= 4.8
    AND f.estimated_revenue_l365d > 0
),
scored AS (
  SELECT *,
    round(100 * (
      0.35 * percent_rank() OVER (ORDER BY estimated_revenue_l365d) +
      0.20 * percent_rank() OVER (ORDER BY occupancy_rate_l365d) +
      0.15 * percent_rank() OVER (ORDER BY revenue_per_bedroom) +
      0.15 * percent_rank() OVER (ORDER BY number_of_reviews_ltm) +
      0.15 * percent_rank() OVER (ORDER BY review_scores_rating)
    ), 1) AS investment_score
  FROM base
)
SELECT *, rank() OVER (ORDER BY investment_score DESC, estimated_revenue_l365d DESC) AS investment_rank
FROM scored;