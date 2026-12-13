import os
from pathlib import Path
import polars as pl
from core import BaseExtractor


class DirectoryFileExtractor(BaseExtractor):
   
    def __init__(self, source_dir: str, pattern: str = "*.xlsx") -> None:
        super().__init__()
        self.source_dir = Path(source_dir)
        self.pattern = pattern
        self.files: list[Path] = []

    @classmethod
    def from_env(cls) -> "DirectoryFileExtractor":
        return cls(
            source_dir=os.getenv("DIR_FONTE_DADOS", "./dados_entrada"),
            pattern=os.getenv("FILE_PATTERN", "*.xlsx"),
        )

    def validate_source(self) -> None:
        if not self.source_dir.exists():
            raise FileNotFoundError(f"Diretório não encontrado: {self.source_dir}")

        self.files = sorted(self.source_dir.glob(self.pattern))
        if not self.files:
            raise FileNotFoundError(
                f"Nenhum arquivo '{self.pattern}' encontrado em {self.source_dir}"
            )

        self.logger.info(f"{len(self.files)} arquivo(s) localizado(s) para extração.")

    def extract(self) -> pl.DataFrame:
        frames: list[pl.DataFrame] = []

        for file_path in self.files:
            self.logger.info(f"Lendo arquivo: {file_path.name}")
            if file_path.suffix.lower() == ".csv":
                df = pl.read_csv(file_path, infer_schema_length=0)
            elif file_path.suffix.lower() in (".xlsx", ".xls"):
                df = pl.read_excel(file_path)
            else:
                raise ValueError(f"Formato não suportado: {file_path.suffix}")

            df = df.with_columns(pl.lit(file_path.name).alias("_source_file"))
            frames.append(df)

        return pl.concat(frames, how="diagonal_relaxed")