-- BigQuery Dataset Setup Script
-- This script creates the required datasets for the data pipeline
-- Run this in BigQuery Console or via bq CLI

-- Create raw dataset for ingested data
CREATE SCHEMA IF NOT EXISTS `raw`
OPTIONS(
  description='Raw data from external sources',
  location='US'
);

-- Create staging dataset for cleaned data
CREATE SCHEMA IF NOT EXISTS `staging`
OPTIONS(
  description='Cleaned and standardized data',
  location='US'
);

-- Create marts dataset for analytics tables
CREATE SCHEMA IF NOT EXISTS `marts`
OPTIONS(
  description='Analytics-ready data marts',
  location='US'
);

