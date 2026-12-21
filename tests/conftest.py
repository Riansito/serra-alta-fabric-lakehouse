"""Shared pytest fixtures for local PySpark tests."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Create a lightweight local SparkSession for Silver transformation unit tests."""
    java_home = os.environ.get("JAVA_HOME")
    if java_home and not (Path(java_home) / "bin" / "java").exists():
        java_bin = shutil.which("java")
        if java_bin:
            os.environ["JAVA_HOME"] = str(Path(java_bin).resolve().parent.parent)
        else:
            os.environ.pop("JAVA_HOME", None)

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("serra-alta-ci-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    yield session
    session.stop()
