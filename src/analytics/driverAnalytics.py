import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from pyspark.sql import functions as F

def buildDriverAnalytics(df):
    return (df.filter(F.col("tripStatus") == "Completed")
            .groupBy("driverId", "driverName", "homeCity")
            .agg(F.countDistinct("tripId").alias("tripCount"),
                 F.round(F.sum("totalAmount"), 2).alias("totalRevenue"),
                 F.round(F.avg("distanceKm"), 2).alias("averageDistanceKm"))
            .orderBy(F.desc("totalRevenue")))
