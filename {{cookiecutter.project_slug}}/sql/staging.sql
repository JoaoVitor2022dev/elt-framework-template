CREATE SCHEMA IF NOT EXISTS staging;

DROP TABLE IF EXISTS staging.{{ cookiecutter.target_table }};

CREATE TABLE staging.{{ cookiecutter.target_table }} AS
SELECT DISTINCT
    *,
    CURRENT_TIMESTAMP AS _loaded_at
FROM raw.{{ cookiecutter.target_table }};