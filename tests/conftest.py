from pathlib import Path
import pytest
from pyspark.sql import SparkSession

SAMPLE = Path(__file__).resolve().parent.parent / "data" / "sample"
AS_OF = "2024-01-31"


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("skypoints-tests")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture
def sample_dir():
    return SAMPLE


@pytest.fixture
def as_of():
    return AS_OF


@pytest.fixture
def staging(spark, sample_dir, as_of):
    """All sample files pushed through the real staging logic."""
    from skypoints.pipeline import build_staging
    from skypoints.readers import read_country, read_master
    from skypoints.transform import country_to_canonical, master_to_canonical

    ts = f"{as_of} 00:00:00"
    frames = [master_to_canonical(read_master(spark, str(sample_dir / "members_2024011*.txt"), ts))]
    for code in ("AUS", "USA", "IND"):
        frames.append(country_to_canonical(read_country(spark, str(sample_dir / f"{code}.csv"), ts), code))
    return build_staging(frames, as_of)
