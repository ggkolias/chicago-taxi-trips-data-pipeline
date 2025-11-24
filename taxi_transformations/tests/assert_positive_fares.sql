-- Custom test: Ensure all fares are positive
-- This test checks that all fare values in the staging table are greater than 0
-- Note: This test may fail if source data contains invalid fare values (fare <= 0 or trip_total <= 0)
-- Expected failures indicate data quality issues that should be investigated

select
    unique_key,
    fare,
    trip_total
from {{ ref('stg_taxi_trips') }}
where fare <= 0
   or trip_total <= 0

