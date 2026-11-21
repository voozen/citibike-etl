import os
from pathlib import Path
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

DATA = ROOT / "data"
ARCHIVE = DATA / "downloads" / "2023-citibike-tripdata.zip"
CSV_DIR = DATA / "csv"
SCRAPED_DIR = DATA / "scraped"
OUTPUT = ROOT / "output"
RUNTIME = ROOT / ".runtime"
TLS_DIR = RUNTIME / "tls"
HADOOP_RUNTIME = RUNTIME / "hadoop"

SOURCE_URL = "https://s3.amazonaws.com/tripdata/2023-citibike-tripdata.zip"
SOURCE_DOCS = "https://citibikenyc.com/system-data"

WEATHER_SCRAPE_URL = "https://www.extremeweatherwatch.com/cities/new-york/year-2023"
WIKIPEDIA_SCRAPE_URL = "https://en.wikipedia.org/wiki/Citi_Bike"

HADOOP_VERSION = os.environ.get("CITIBIKE_HADOOP_VERSION", "3.4.3")
HADOOP_URL = os.environ.get(
    "CITIBIKE_HADOOP_URL",
    f"https://dlcdn.apache.org/hadoop/common/hadoop-{HADOOP_VERSION}/hadoop-{HADOOP_VERSION}.tar.gz",
)
HADOOP_FALLBACK_URL = (
    f"https://archive.apache.org/dist/hadoop/common/hadoop-{HADOOP_VERSION}/hadoop-{HADOOP_VERSION}.tar.gz"
)
HDFS_URI = os.environ.get("CITIBIKE_HDFS_URI", "hdfs://127.0.0.1:9000")
HDFS_BASE = os.environ.get("CITIBIKE_HDFS_BASE", "/citibike/2023")

LOCAL_MONGO_PORT = int(os.environ.get("CITIBIKE_MONGO_PORT", "27019"))
MONGO_URI = os.environ.get("CITIBIKE_MONGO_URI", "").strip()
MONGO_USER = os.environ.get("CITIBIKE_MONGO_USER", "citibike_app").strip()
MONGO_PASSWORD = os.environ.get("CITIBIKE_MONGO_PASSWORD", "").strip()
MONGO_TLS_CA = os.environ.get("CITIBIKE_MONGO_TLS_CA", "").strip()
MONGO_CACHE_GB = float(os.environ.get("CITIBIKE_MONGO_CACHE_GB", "1"))

ATLAS_URI = os.environ.get("CITIBIKE_ATLAS_URI", "").strip()
ATLAS_DATABASE = os.environ.get("CITIBIKE_ATLAS_DATABASE", "citibike_2023").strip()

MIN_BYTES = 5_000_000_000

SAMPLE_DATABASE = "citibike_demo"
FULL_DATABASE = "citibike_2023"
