CREATE DATABASE calango_dw;
\c calango_dw
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE TABLE IF NOT EXISTS bronze.raw_users    (run_id TEXT NOT NULL, ingested_at TIMESTAMPTZ DEFAULT now(), payload JSONB NOT NULL);
CREATE TABLE IF NOT EXISTS bronze.raw_products (run_id TEXT NOT NULL, ingested_at TIMESTAMPTZ DEFAULT now(), payload JSONB NOT NULL);
CREATE TABLE IF NOT EXISTS bronze.raw_carts    (run_id TEXT NOT NULL, ingested_at TIMESTAMPTZ DEFAULT now(), payload JSONB NOT NULL);
