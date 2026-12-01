-- One PostgreSQL container serves both Airflow's metadata DB and the analytics warehouse.
CREATE ROLE taxi LOGIN PASSWORD 'taxi';
CREATE DATABASE taxi OWNER taxi;
