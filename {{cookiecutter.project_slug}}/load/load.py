import polars as pl
from core import BaseLoader, DbConfig


class PostgresRawLoader(BaseLoader):
   
    def __init__(self, db_config: DbConfig, if_table_exists: str = "replace") -> None:
        super().__init__(db_config)
        self.if_table_exists = if_table_exists

    def load_raw(
        self, df: pl.DataFrame, table_name: str, schema: str = "raw"
    ) -> None:
        full_table = f"{schema}.{table_name}"
        self.logger.info(
            f"Carregando {df.height} linhas em '{full_table}' (modo: {self.if_table_exists})..."
        )

        # Mantém tudo como texto na camada raw; tipagem forte fica no sql/staging.sql
        df_raw = df.with_columns([pl.col(col).cast(pl.Utf8) for col in df.columns])

        df_raw.write_database(
            table_name=full_table,
            connection=self.db_config.connection_uri,
            if_table_exists=self.if_table_exists,
        )

        self.logger.info(f"Carga em '{full_table}' finalizada com sucesso.")