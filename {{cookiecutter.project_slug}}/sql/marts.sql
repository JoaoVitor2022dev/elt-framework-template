CREATE SCHEMA IF NOT EXISTS marts;

DROP TABLE IF EXISTS marts.{{ cookiecutter.target_table }};

CREATE TABLE marts.{{ cookiecutter.target_table }} AS
SELECT
    *
FROM staging.{{ cookiecutter.target_table }};