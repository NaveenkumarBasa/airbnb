-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Silver Pipeline
-- MAGIC
-- MAGIC Lakeflow Declarative Pipeline source. Reads the bronze tables in `airbnb_db.default`, casts columns to proper data types,
-- MAGIC cleans values (t/f to boolean, `$` prices to decimal, empty strings to NULL) and writes silver materialized views to `airbnb_db.default`.
-- MAGIC Run it through the **airbnb_silver_pipeline** pipeline, not directly.

-- COMMAND ----------

-- DBTITLE 1,silver_neighbourhoods
CREATE OR REFRESH MATERIALIZED VIEW silver_neighbourhoods (
  CONSTRAINT valid_neighbourhood EXPECT (neighbourhood IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Silver: cleaned neighbourhoods'
AS SELECT
  nullif(trim(neighbourhood_group), '') AS neighbourhood_group,
  trim(neighbourhood) AS neighbourhood,
  _ingested_at
FROM airbnb_db.default.bronze_neighbourhoods;

-- COMMAND ----------

-- DBTITLE 1,silver_listings
CREATE OR REFRESH MATERIALIZED VIEW silver_listings (
  CONSTRAINT valid_id EXPECT (listing_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_price EXPECT (price IS NULL OR price >= 0),
  CONSTRAINT valid_coordinates EXPECT (latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180)
)
COMMENT 'Silver: typed and cleaned listings'
AS SELECT
  try_cast(id AS BIGINT) AS listing_id,
  listing_url,
  try_cast(scrape_id AS BIGINT) AS scrape_id,
  try_cast(last_scraped AS DATE) AS last_scraped,
  source,
  name,
  description,
  neighborhood_overview,
  picture_url,
  try_cast(host_id AS BIGINT) AS host_id,
  host_url,
  try_cast(host_profile_id AS BIGINT) AS host_profile_id,
  host_profile_url,
  host_name,
  try_cast(host_since AS DATE) AS host_since,
  try_cast(hosts_time_as_user_years AS INT) AS hosts_time_as_user_years,
  try_cast(hosts_time_as_user_months AS INT) AS hosts_time_as_user_months,
  try_cast(hosts_time_as_host_years AS INT) AS hosts_time_as_host_years,
  try_cast(hosts_time_as_host_months AS INT) AS hosts_time_as_host_months,
  host_location,
  host_about,
  host_response_time,
  try_cast(regexp_replace(host_response_rate, '%', '') AS DECIMAL(5,2)) / 100 AS host_response_rate,
  try_cast(regexp_replace(host_acceptance_rate, '%', '') AS DECIMAL(5,2)) / 100 AS host_acceptance_rate,
  CASE host_is_superhost WHEN 't' THEN true WHEN 'f' THEN false END AS host_is_superhost,
  host_thumbnail_url,
  host_picture_url,
  host_neighbourhood,
  try_cast(host_listings_count AS INT) AS host_listings_count,
  try_cast(host_total_listings_count AS INT) AS host_total_listings_count,
  nullif(host_verifications, 'None') AS host_verifications,
  CASE host_has_profile_pic WHEN 't' THEN true WHEN 'f' THEN false END AS host_has_profile_pic,
  CASE host_identity_verified WHEN 't' THEN true WHEN 'f' THEN false END AS host_identity_verified,
  neighbourhood,
  neighbourhood_cleansed,
  neighbourhood_group_cleansed,
  try_cast(latitude AS DOUBLE) AS latitude,
  try_cast(longitude AS DOUBLE) AS longitude,
  property_type,
  room_type,
  try_cast(accommodates AS INT) AS accommodates,
  coalesce(
    try_cast(bathrooms AS DECIMAL(4,1)),
    CASE WHEN lower(bathrooms_text) LIKE '%half%' THEN 0.5
         ELSE try_cast(regexp_extract(bathrooms_text, '([0-9.]+)', 1) AS DECIMAL(4,1)) END
  ) AS bathrooms,
  bathrooms_text,
  coalesce(lower(bathrooms_text) LIKE '%shared%', false) AS is_shared_bathroom,
  try_cast(bedrooms AS INT) AS bedrooms,
  try_cast(beds AS INT) AS beds,
  from_json(amenities, 'ARRAY<STRING>') AS amenities,
  try_cast(regexp_replace(price, '[$,]', '') AS DECIMAL(10,2)) AS price,
  try_cast(price_quote_checkin_date AS DATE) AS price_quote_checkin_date,
  try_cast(price_quote_checkout_date AS DATE) AS price_quote_checkout_date,
  try_cast(price_quote_total_price AS DECIMAL(12,2)) AS price_quote_total_price,
  try_cast(price_quote_price_per_night AS DECIMAL(10,2)) AS price_quote_price_per_night,
  price_quote_raw,
  try_cast(minimum_nights AS INT) AS minimum_nights,
  try_cast(maximum_nights AS INT) AS maximum_nights,
  try_cast(minimum_minimum_nights AS INT) AS minimum_minimum_nights,
  try_cast(maximum_minimum_nights AS INT) AS maximum_minimum_nights,
  try_cast(minimum_maximum_nights AS INT) AS minimum_maximum_nights,
  try_cast(maximum_maximum_nights AS INT) AS maximum_maximum_nights,
  try_cast(minimum_nights_avg_ntm AS DOUBLE) AS minimum_nights_avg_ntm,
  try_cast(maximum_nights_avg_ntm AS DOUBLE) AS maximum_nights_avg_ntm,
  calendar_updated,
  CASE has_availability WHEN 't' THEN true WHEN 'f' THEN false END AS has_availability,
  try_cast(availability_30 AS INT) AS availability_30,
  try_cast(availability_60 AS INT) AS availability_60,
  try_cast(availability_90 AS INT) AS availability_90,
  try_cast(availability_365 AS INT) AS availability_365,
  try_cast(calendar_last_scraped AS DATE) AS calendar_last_scraped,
  try_cast(number_of_reviews AS INT) AS number_of_reviews,
  try_cast(number_of_reviews_ltm AS INT) AS number_of_reviews_ltm,
  try_cast(number_of_reviews_l30d AS INT) AS number_of_reviews_l30d,
  try_cast(availability_eoy AS INT) AS availability_eoy,
  try_cast(number_of_reviews_ly AS INT) AS number_of_reviews_ly,
  try_cast(estimated_occupancy_l365d AS INT) AS estimated_occupancy_l365d,
  try_cast(estimated_revenue_l365d AS DECIMAL(12,2)) AS estimated_revenue_l365d,
  try_cast(first_review AS DATE) AS first_review,
  try_cast(last_review AS DATE) AS last_review,
  try_cast(review_scores_rating AS DECIMAL(3,2)) AS review_scores_rating,
  try_cast(review_scores_accuracy AS DECIMAL(3,2)) AS review_scores_accuracy,
  try_cast(review_scores_cleanliness AS DECIMAL(3,2)) AS review_scores_cleanliness,
  try_cast(review_scores_checkin AS DECIMAL(3,2)) AS review_scores_checkin,
  try_cast(review_scores_communication AS DECIMAL(3,2)) AS review_scores_communication,
  try_cast(review_scores_location AS DECIMAL(3,2)) AS review_scores_location,
  try_cast(review_scores_value AS DECIMAL(3,2)) AS review_scores_value,
  license,
  CASE instant_bookable WHEN 't' THEN true WHEN 'f' THEN false END AS instant_bookable,
  try_cast(calculated_host_listings_count AS INT) AS calculated_host_listings_count,
  try_cast(calculated_host_listings_count_entire_homes AS INT) AS calculated_host_listings_count_entire_homes,
  try_cast(calculated_host_listings_count_private_rooms AS INT) AS calculated_host_listings_count_private_rooms,
  try_cast(calculated_host_listings_count_shared_rooms AS INT) AS calculated_host_listings_count_shared_rooms,
  try_cast(reviews_per_month AS DECIMAL(6,2)) AS reviews_per_month,
  _ingested_at
FROM airbnb_db.default.bronze_listings;

-- COMMAND ----------

-- DBTITLE 1,silver_calendar
CREATE OR REFRESH MATERIALIZED VIEW silver_calendar (
  CONSTRAINT valid_listing EXPECT (listing_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_date EXPECT (calendar_date IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_nights EXPECT (minimum_nights <= maximum_nights)
)
COMMENT 'Silver: typed and cleaned calendar availability'
AS SELECT
  try_cast(listing_id AS BIGINT) AS listing_id,
  try_cast(date AS DATE) AS calendar_date,
  CASE available WHEN 't' THEN true WHEN 'f' THEN false END AS available,
  try_cast(minimum_nights AS INT) AS minimum_nights,
  try_cast(maximum_nights AS INT) AS maximum_nights,
  _ingested_at
FROM airbnb_db.default.bronze_calendar;

-- COMMAND ----------

-- DBTITLE 1,silver_reviews
CREATE OR REFRESH MATERIALIZED VIEW silver_reviews (
  CONSTRAINT valid_review_id EXPECT (review_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_listing EXPECT (listing_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_review_date EXPECT (review_date IS NOT NULL)
)
COMMENT 'Silver: typed and cleaned reviews'
AS SELECT
  try_cast(id AS BIGINT) AS review_id,
  try_cast(listing_id AS BIGINT) AS listing_id,
  try_cast(date AS DATE) AS review_date,
  try_cast(reviewer_id AS BIGINT) AS reviewer_id,
  nullif(trim(reviewer_name), '') AS reviewer_name,
  nullif(trim(regexp_replace(comments, '<br\\s*/?>', '\n')), '') AS comments,
  _ingested_at
FROM airbnb_db.default.bronze_reviews;
