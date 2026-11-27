import os
import sys
from pyspark.sql import SparkSession

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.sql import SparkSession

def createSparkSession():
    return (SparkSession.builder
            .appName("TaxiAnalyticsSpark")
            .master("local[4]")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate())
