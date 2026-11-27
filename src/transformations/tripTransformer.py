import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from pyspark.sql import functions as F

def transformTrips(df):
    return (df.withColumn("totalAmount", F.round(F.col("fareAmount") + F.col("tipAmount"), 2))
              .withColumn("durationHours", F.col("durationMinutes") / 60.0)
              .withColumn("averageSpeed", F.round(F.col("distanceKm") / F.col("durationHours"), 2))
              .withColumn("distanceCategory",
                          F.when(F.col("distanceKm") < 5, "Short")
                           .when(F.col("distanceKm") <= 15, "Medium")
                           .otherwise("Long"))
              .withColumn("isLongTrip", F.col("distanceKm") > 20))
