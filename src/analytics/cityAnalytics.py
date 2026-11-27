import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from pyspark.sql import functions as F

def buildCityAnalytics(df):
    return (df.filter(F.col("tripStatus") == "Completed")
            .groupBy(F.col("pickupCity").alias("city"))
            .agg(F.countDistinct("tripId").alias("tripCount"),
                 F.round(F.sum("totalAmount"), 2).alias("totalRevenue"),
                 F.countDistinct("driverId").alias("driverCount"))
            .orderBy(F.desc("totalRevenue")))
