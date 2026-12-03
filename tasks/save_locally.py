"""Prefect task for parsing a downloaded dataset file into a DataFrame."""

import pandas as pd
from prefect import task


@task
def parse_dataset(path: str, delimiter: str, skiprows: int = 0, low_memory: bool = True) -> pd.DataFrame:
    """Read a delimited file from the local filesystem into a DataFrame.

    ``low_memory=False`` infers each column's type from the whole file instead of chunk by chunk. A file
    whose columns hold numbers in some chunks and text in others (e.g. WHO FluNet) needs it, or the
    column mixes types and cannot be written to Parquet; it costs more memory while reading.
    """
    return pd.read_csv(path, sep=delimiter, skiprows=skiprows, low_memory=low_memory)
