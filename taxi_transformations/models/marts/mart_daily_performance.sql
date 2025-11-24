{{
  config(
    materialized='table',
  )
}}

-- Data Mart: Daily Performance Metrics
-- Purpose: Provide daily aggregated performance metrics by company and payment type
-- Use Cases:
--   - Business performance dashboards
--   - Revenue analysis by company
--   - Payment method trends
--   - Operational efficiency metrics
-- Key Metrics:
--   - Trip counts and revenue totals
--   - Average fare, distance, and duration
--   - Tip statistics
--   - Fleet utilization (unique taxis)
--   - Revenue efficiency (revenue per hour)

with daily_stats as (
    -- Aggregate metrics by date, company, and payment type
    -- This CTE performs the main aggregation logic
    select
        trip_start_date as trip_date,
        company,
        payment_type,
        
        -- Count metrics
        count(*) as total_trips,
        count(distinct taxi_id) as unique_taxis,
        
        -- Revenue metrics
        sum(trip_total) as total_revenue,
        avg(fare) as avg_fare,
        avg(trip_total) as avg_trip_cost,
        
        -- Distance metrics
        sum(trip_miles) as total_miles,
        avg(trip_miles) as avg_trip_distance,
        
        -- Time metrics (convert seconds to hours/minutes)
        sum(trip_seconds) / 3600.0 as total_hours,
        avg(trip_seconds) / 60.0 as avg_trip_duration_minutes,
        
        -- Tip metrics
        sum(tips) as total_tips,
        avg(tip_percentage) as avg_tip_percentage,
        
        -- Efficiency metrics
        avg(avg_speed_mph) as avg_speed_mph,
        avg(cost_per_mile) as avg_cost_per_mile
    from {{ ref('stg_taxi_trips') }}
    group by trip_start_date, company, payment_type
)

select
    -- Dimension columns
    trip_date,
    company,
    payment_type,
    
    -- Count metrics
    total_trips,
    unique_taxis,
    
    -- Revenue metrics (rounded to 2 decimal places for readability)
    round(total_revenue, 2) as total_revenue,
    round(avg_fare, 2) as avg_fare,
    round(avg_trip_cost, 2) as avg_trip_cost,
    
    -- Distance metrics
    round(total_miles, 2) as total_miles,
    round(avg_trip_distance, 2) as avg_trip_distance,
    
    -- Time metrics
    round(total_hours, 2) as total_hours,
    round(avg_trip_duration_minutes, 2) as avg_trip_duration_minutes,
    
    -- Tip metrics
    round(total_tips, 2) as total_tips,
    round(avg_tip_percentage, 2) as avg_tip_percentage,
    
    -- Efficiency metrics
    round(avg_speed_mph, 2) as avg_speed_mph,
    round(avg_cost_per_mile, 2) as avg_cost_per_mile,
    
    -- Revenue efficiency: revenue per hour of operation
    -- nullif prevents division by zero
    round(total_revenue / nullif(total_hours, 0), 2) as revenue_per_hour
from daily_stats
