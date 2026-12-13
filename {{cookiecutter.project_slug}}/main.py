import sys
from pathlib import Path
from dotenv import load_dotenv

# 1. Bootstrap: garante a raiz do projeto no sys.path e carrega o .env antes dos imports internos
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(dotenv_path=PROJECT_ROOT / ".env", override=True)

.from core import DbConfig, ETLPipeline
.from extract import DirectoryFileExtractor
.from load import PostgresRawLoader


def main() -> None:
    db_config = DbConfig.from_env()
    extractor = DirectoryFileExtractor.from_env()
    loader = PostgresRawLoader(db_config=db_config, if_table_exists="replace")

    sql_steps = [
        PROJECT_ROOT / "sql" / "staging.sql",
        PROJECT_ROOT / "sql" / "marts.sql",
    ]

    pipeline = ETLPipeline(
        extractor=extractor,
        loader=loader,
        target_table="{{ cookiecutter.target_table }}",
        sql_steps=sql_steps,
    )
    pipeline.run()


if __name__ == "__main__":
    main()