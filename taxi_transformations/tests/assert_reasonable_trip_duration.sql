-- Custom test: Ensure trip durations are between 1 minute and 24 hours
-- This test checks that all trip durations fall within reasonable business bounds
-- Note: This test may fail if source data contains trips with unreasonable durations
-- Expected failures indicate data quality issues that should be investigated

select
    unique_key,
    trip_seconds,
    trip_seconds / 60.0 as trip_duration_minutes,
    trip_seconds / 3600.0 as trip_duration_hours
from {{ ref('stg_taxi_trips') }}
where trip_seconds < 60  -- Less than 1 minute
   or trip_seconds > 86400  -- More than 24 hours (86400 seconds)

