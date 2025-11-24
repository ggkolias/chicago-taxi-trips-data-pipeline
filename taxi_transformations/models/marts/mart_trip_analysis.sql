{{
  config(
    materialized='table',
  )
}}

-- Data Mart: Trip-Level Analysis
-- Purpose: Provide trip-level analytical table with enriched dimensions and categories
-- Use Cases:
--   - Trip pattern analysis
--   - Time-based segmentation
--   - Distance-based segmentation
--   - Weekend vs weekday analysis
--   - Payment method analysis
-- Key Features:
--   - Time of day categories (Morning/Afternoon/Evening/Night)
--   - Distance categories (Short/Medium/Long)
--   - Day of week and weekend flags
--   - Business-relevant columns only (excludes geographic details)

select
    -- Primary key
    unique_key,
    
    -- Date/time dimensions
    trip_start_date,
    trip_start_timestamp,
    trip_end_timestamp,
    
    -- Trip duration (calculated from seconds)
    -- Convert to minutes and hours for easier analysis
    trip_seconds / 60.0 as trip_duration_minutes,
    trip_seconds / 3600.0 as trip_duration_hours,
    
    -- Time of day category
    -- Categorizes trips into time periods for analysis
    -- Morning: 5 AM - 11 AM (rush hour, business hours)
    -- Afternoon: 12 PM - 4 PM (lunch, mid-day)
    -- Evening: 5 PM - 9 PM (evening rush, dinner)
    -- Night: 10 PM - 4 AM (late night, early morning)
    case
        when extract(hour from trip_start_timestamp) between 5 and 11 then 'Morning'
        when extract(hour from trip_start_timestamp) between 12 and 16 then 'Afternoon'
        when extract(hour from trip_start_timestamp) between 17 and 21 then 'Evening'
        else 'Night'
    end as time_of_day_category,
    
    -- Distance category
    -- Categorizes trips by distance for segmentation analysis
    -- Short: < 2 miles (local trips)
    -- Medium: 2-5 miles (typical city trips)
    -- Long: > 5 miles (long-distance trips)
    case
        when trip_miles < 2 then 'Short'
        when trip_miles between 2 and 5 then 'Medium'
        else 'Long'
    end as distance_category,
    
    -- Day of week
    -- Converts numeric day (1=Sunday) to day name for readability
    case trip_start_day_of_week
        when 1 then 'Sunday'
        when 2 then 'Monday'
        when 3 then 'Tuesday'
        when 4 then 'Wednesday'
        when 5 then 'Thursday'
        when 6 then 'Friday'
        when 7 then 'Saturday'
    end as day_of_week,
    
    -- Weekend flag
    -- Boolean flag indicating if trip occurred on weekend (Saturday or Sunday)
    -- Useful for comparing weekend vs weekday patterns
    case
        when trip_start_day_of_week in (1, 7) then true
        else false
    end as is_weekend,
    
    -- Fare per mile (from staging layer)
    -- Pre-calculated metric for cost efficiency analysis
    cost_per_mile as fare_per_mile,
    
    -- Business-relevant columns only
    -- Excludes geographic details (lat/long, census tracts) for focused analytics
    company,
    payment_type,
    trip_miles,
    fare,
    tips,
    trip_total,
    avg_speed_mph
from {{ ref('stg_taxi_trips') }}
