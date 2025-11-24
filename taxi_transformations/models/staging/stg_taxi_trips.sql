{{
  config(
    materialized='table',
  )
}}

-- Staging model: Cleaned and standardized taxi trips data
-- Purpose: Transform raw data into a clean, standardized format suitable for analytics
-- Key transformations:
--   1. Filter invalid records (null timestamps, negative values)
--   2. Extract date and time components for time-based analysis
--   3. Calculate derived metrics (speed, cost per mile, tip percentage)

with source_data as (
    -- Select all columns from raw table
    select
        unique_key,
        taxi_id,
        trip_start_timestamp,
        trip_end_timestamp,
        trip_seconds,
        trip_miles,
        pickup_census_tract,
        dropoff_census_tract,
        pickup_community_area,
        dropoff_community_area,
        fare,
        tips,
        tolls,
        extras,
        trip_total,
        payment_type,
        company,
        pickup_latitude,
        pickup_longitude,
        dropoff_latitude,
        dropoff_longitude
    from {{ source('raw', 'taxi_trips_raw') }}
    -- Data quality filters: Remove invalid records
    -- These filters ensure data integrity for downstream analytics
    where trip_start_timestamp is not null      -- Must have start time
        and trip_end_timestamp is not null        -- Must have end time
        and trip_seconds > 0                      -- Trip duration must be positive
        and trip_miles >= 0                       -- Distance cannot be negative
        and fare >= 0                             -- Fare cannot be negative
        and trip_total >= 0                       -- Total cost cannot be negative
)

select
    -- Original columns (passed through)
    unique_key,
    taxi_id,
    trip_start_timestamp,
    trip_end_timestamp,
    trip_seconds,
    trip_miles,
    pickup_census_tract,
    dropoff_census_tract,
    pickup_community_area,
    dropoff_community_area,
    fare,
    tips,
    tolls,
    extras,
    trip_total,
    payment_type,
    company,
    pickup_latitude,
    pickup_longitude,
    dropoff_latitude,
    dropoff_longitude,
    
    -- Date/time extractions for time-based analysis
    date(trip_start_timestamp) as trip_start_date,
    date(trip_end_timestamp) as trip_end_date,
    extract(hour from trip_start_timestamp) as trip_start_hour,
    extract(dayofweek from trip_start_timestamp) as trip_start_day_of_week,
    
    -- Calculated metrics
    -- Average speed: miles per hour (handles division by zero)
    case
        when trip_seconds > 0 then round(trip_miles / (trip_seconds / 3600.0), 2)
        else null
    end as avg_speed_mph,
    
    -- Cost per mile: total cost divided by distance (handles division by zero)
    case
        when trip_miles > 0 then round(trip_total / trip_miles, 2)
        else null
    end as cost_per_mile,
    
    -- Tip percentage: tips as percentage of fare (handles division by zero)
    case
        when fare > 0 then round((tips / fare) * 100, 2)
        else null
    end as tip_percentage
from source_data
