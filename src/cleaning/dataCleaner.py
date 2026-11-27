import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from pyspark.sql import functions as F

def cleanTrips(df):
    df = (df.withColumn("tripStatus", F.initcap(F.trim("tripStatus")))
            .withColumn("paymentMethod", F.initcap(F.trim("paymentMethod")))
            .withColumn("vehicleType", F.initcap(F.trim("vehicleType"))))
    required = ["tripId", "driverId", "pickupZoneId", "dropoffZoneId",
                "tripDate", "durationMinutes", "distanceKm", "fareAmount"]
    return (df.dropna(subset=required).dropDuplicates(["tripId"])
              .fillna({"tipAmount": 0.0, "paymentMethod": "Unknown",
                       "tripStatus": "Unknown", "vehicleType": "Unknown"})
              .filter((F.col("durationMinutes") > 0) &
                      (F.col("distanceKm") > 0) &
                      (F.col("fareAmount") >= 0) &
                      (F.col("tipAmount") >= 0)))

def cleanDrivers(df):
    return (df.withColumn("driverName", F.trim("driverName"))
              .withColumn("homeCity", F.initcap(F.trim("homeCity")))
              .withColumn("driverStatus", F.initcap(F.trim("driverStatus")))
              .dropna(subset=["driverId", "driverName"])
              .dropDuplicates(["driverId"]))

def cleanZones(df):
    return (df.withColumn("zoneName", F.initcap(F.trim("zoneName")))
              .withColumn("city", F.initcap(F.trim("city")))
              .dropna(subset=["zoneId", "zoneName", "city"])
              .dropDuplicates(["zoneId"]))
