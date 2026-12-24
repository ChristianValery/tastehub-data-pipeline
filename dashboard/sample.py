"""
Recorded sample of the database, for the online demo.

`python -m dashboard.sample` copies the tables of PostgreSQL to Parquet files, with
the main figures computed by PostgreSQL. The dashboard then reads these files with
DuckDB, a database that runs inside Python: same queries, but no server.
"""

import json
import tempfile
from pathlib import Path

import duckdb
from sqlalchemy import Connection, Engine, create_engine, event
from sqlalchemy.dialects import postgresql

from tastehub import config, indicators
from tastehub.indicators import Filters
from tastehub.models import Base

SAMPLE_FOLDER = Path(__file__).parent / "sample_data"
FIGURES_FILE = "figures.json"


def compute_figures(connection: Connection) -> dict[str, str]:
    """Compute the figures that must be the same in PostgreSQL and in the sample."""
    first_day, last_day = indicators.get_sales_period(connection)
    history = indicators.get_summary(connection, Filters(first_day, last_day))
    figures = {
        "first_day": first_day,
        "last_day": last_day,
        "revenue": history.revenue,
        "number_of_sales": history.number_of_sales,
    }
    last_window = indicators.get_last_live_window(connection)
    if last_window is not None:
        windows = indicators.get_live_windows(connection, last_window.date())
        figures |= {
            "live_day": last_window.date(),
            "live_revenue": sum(window.revenue for window in windows),
            "live_number_of_sales": sum(window.number_of_sales for window in windows),
        }
    return {name: str(value) for name, value in figures.items()}


def export_sample(engine: Engine, folder: Path) -> None:
    """Copy every table to a Parquet file, all as they are at the same moment."""
    folder.mkdir(parents=True, exist_ok=True)
    engine = engine.execution_options(isolation_level="REPEATABLE READ")
    with engine.connect() as connection, tempfile.TemporaryDirectory() as temporary_folder:
        for table in Base.metadata.sorted_tables:
            csv_file = Path(temporary_folder) / f"{table.name}.csv"
            keys = ", ".join(column.name for column in table.primary_key)
            with csv_file.open("wb") as file, connection.connection.cursor() as cursor:
                cursor.copy_expert(
                    f"COPY (SELECT * FROM {table.name} ORDER BY {keys}) "
                    "TO STDOUT WITH (FORMAT csv, HEADER)", file)
            # Same types as in PostgreSQL, so that amounts stay exact
            types = {
                column.name: column.type.compile(dialect=postgresql.dialect())
                for column in table.columns}
            duckdb.read_csv(str(csv_file), header=True, dtype=types).write_parquet(
                str(folder / f"{table.name}.parquet"), compression="zstd")
        figures = compute_figures(connection)
    (folder / FIGURES_FILE).write_text(json.dumps(figures, indent=2) + "\n", encoding="utf-8")


def create_sample_engine(folder: Path = SAMPLE_FOLDER) -> Engine:
    """Create a connection to the sample, where each file is seen as a table."""
    engine = create_engine("duckdb:///:memory:")

    @event.listens_for(engine, "connect")
    def create_views(connection, _):
        for table in Base.metadata.sorted_tables:
            file = (folder / f"{table.name}.parquet").as_posix().replace("'", "''")
            connection.execute(f"CREATE VIEW {table.name} AS SELECT * FROM '{file}'")

    return engine


if __name__ == "__main__":
    export_sample(config.create_database_engine(), SAMPLE_FOLDER)
