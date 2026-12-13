import logging
import os
import sys
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path

import polars as pl
from sqlalchemy import create_engine, text


class BaseComponent:
    """Classe base que injeta o logger padronizado em todos os módulos do framework."""

    def __init__(self) -> None:
        self.logger = logging.getLogger(self.__class__.__name__)
        if not self.logger.handlers:
            self.logger.setLevel(logging.INFO)
            handler = logging.StreamHandler(sys.stdout)
            formatter = logging.Formatter(
                "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S",
            )
            handler.setFormatter(formatter)
            self.logger.addHandler(handler)
            self.logger.propagate = False


@dataclass(frozen=True)
class DbConfig:
    """Configuração do banco de destino (Data Warehouse)."""

    host: str
    port: int
    database: str
    user: str
    password: str

    @classmethod
    def from_env(cls, prefix: str = "DEST_DB") -> "DbConfig":
        return cls(
            host=os.getenv(f"{prefix}_HOST", "localhost"),
            port=int(os.getenv(f"{prefix}_PORT", "5432")),
            database=os.getenv(f"{prefix}_NAME", "warehouse_pme"),
            user=os.getenv(f"{prefix}_USER", "postgres"),
            password=os.getenv(f"{prefix}_PASSWORD", ""),
        )

    @property
    def connection_uri(self) -> str:
        return (
            f"postgresql+psycopg2://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )


@dataclass(frozen=True)
class SourceDbConfig:
    """Configuração genérica para bancos de origem (SQL Server, Postgres, MySQL)."""

    driver: str
    host: str
    port: int
    database: str
    user: str
    password: str

    @classmethod
    def from_env(cls, prefix: str = "SRC_DB") -> "SourceDbConfig":
        return cls(
            driver=os.getenv(f"{prefix}_DRIVER", "postgresql+psycopg2"),
            host=os.getenv(f"{prefix}_HOST", "localhost"),
            port=int(os.getenv(f"{prefix}_PORT", "5432")),
            database=os.getenv(f"{prefix}_NAME", ""),
            user=os.getenv(f"{prefix}_USER", ""),
            password=os.getenv(f"{prefix}_PASSWORD", ""),
        )

    @property
    def connection_uri(self) -> str:
        return (
            f"{self.driver}://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )


@dataclass(frozen=True)
class ApiConfig:
    """Configuração para fontes baseadas em API REST."""

    base_url: str
    token: str = ""
    timeout: int = 30
    headers: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_env(cls, prefix: str = "API") -> "ApiConfig":
        token = os.getenv(f"{prefix}_TOKEN", "")
        default_headers = {"Accept": "application/json"}
        if token:
            default_headers["Authorization"] = f"Bearer {token}"

        return cls(
            base_url=os.getenv(f"{prefix}_BASE_URL", "").rstrip("/"),
            token=token,
            timeout=int(os.getenv(f"{prefix}_TIMEOUT", "30")),
            headers=default_headers,
        )


class BaseExtractor(BaseComponent, ABC):
    @abstractmethod
    def validate_source(self) -> None:
        """Valida se a fonte existe antes de iniciar a extração."""

    @abstractmethod
    def extract(self) -> pl.DataFrame:
        """Executa a leitura e retorna um Polars DataFrame."""


class BaseLoader(BaseComponent, ABC):
    def __init__(self, db_config: DbConfig) -> None:
        super().__init__()
        self.db_config = db_config
        self.engine = create_engine(db_config.connection_uri)

    @abstractmethod
    def load_raw(
        self, df: pl.DataFrame, table_name: str, schema: str = "raw"
    ) -> None:
        """Carrega os dados brutos na camada raw."""

    def execute_sql_file(self, sql_path: Path) -> None:
        """Executa scripts SQL puros de transformação (staging e marts)."""
        if not sql_path.exists():
            raise FileNotFoundError(f"Arquivo SQL não encontrado: {sql_path}")

        self.logger.info(f"Executando transformação SQL: {sql_path.name}")
        sql_content = sql_path.read_text(encoding="utf-8")

        with self.engine.begin() as conn:
            conn.execute(text(sql_content))

        self.logger.info(f"Transformação concluída: {sql_path.name}")


class ETLPipeline(BaseComponent):
    def __init__(
        self,
        extractor: BaseExtractor,
        loader: BaseLoader,
        target_table: str,
        sql_steps: list[Path] | None = None,
    ) -> None:
        super().__init__()
        self.extractor = extractor
        self.loader = loader
        self.target_table = target_table
        self.sql_steps = sql_steps or []

    def run(self) -> None:
        start_time = time.perf_counter()
        self.logger.info(f"=== Iniciando Pipeline: {self.target_table} ===")

        try:
            self.extractor.validate_source()
            df = self.extractor.extract()

            if df.is_empty():
                self.logger.warning("DataFrame vazio retornado. Abortando carga.")
                return

            self.logger.info(f"Extração finalizada: {df.height} linhas | {df.width} colunas.")
            self.loader.load_raw(df=df, table_name=self.target_table, schema="raw")

            for sql_file in self.sql_steps:
                self.loader.execute_sql_file(sql_file)

            elapsed = time.perf_counter() - start_time
            self.logger.info(f"=== Pipeline concluído com sucesso em {elapsed:.2f}s ===")

        except Exception as exc:
            self.logger.exception(f"Falha crítica no pipeline {self.target_table}: {exc}")
            raise