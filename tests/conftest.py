from __future__ import annotations

import os
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")

from sc_pipeline.bronze.ingest import add_ingest_metadata, normalize_columns, read_landing  # noqa: E402

SAMPLE = Path(__file__).resolve().parents[1] / "data" / "sample" / "shipments_sample.csv"


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("sc-pipeline-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def sample_csv():
    return SAMPLE


@pytest.fixture(scope="session")
def bronze_df(spark):
    return add_ingest_metadata(normalize_columns(read_landing(spark, str(SAMPLE))), "test")


@pytest.fixture
def local_cfg(tmp_path, monkeypatch):
    from sc_pipeline.config import load_config

    monkeypatch.setenv("SC_BASE_PATH", str(tmp_path))
    monkeypatch.setenv("SC_TABLE_FORMAT", "parquet")
    os.makedirs(tmp_path / "landing" / "shipments")
    return load_config()
