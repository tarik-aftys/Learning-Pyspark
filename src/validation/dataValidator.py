import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from pyspark.sql import functions as F

def validateTrips(trips, drivers, zones):
    duplicateIds = trips.groupBy("tripId").count().filter(F.col("count") > 1).count()
    invalidAmounts = trips.filter((F.col("fareAmount") < 0) | (F.col("tipAmount") < 0)).count()
    unknownDrivers = (trips.select("driverId").distinct()
                      .join(drivers.select("driverId").distinct(), "driverId", "left_anti").count())
    zoneIds = zones.select("zoneId").distinct()
    unknownPickup = (trips.select(F.col("pickupZoneId").alias("zoneId"))
                     .distinct().join(zoneIds, "zoneId", "left_anti").count())
    unknownDropoff = (trips.select(F.col("dropoffZoneId").alias("zoneId"))
                      .distinct().join(zoneIds, "zoneId", "left_anti").count())
    report = {"tripCount": trips.count(), "duplicateTripIds": duplicateIds,
              "invalidAmounts": invalidAmounts, "unknownDrivers": unknownDrivers,
              "unknownPickupZones": unknownPickup, "unknownDropoffZones": unknownDropoff}
    if any(v for k, v in report.items() if k != "tripCount"):
        raise ValueError(f"Data quality validation failed: {report}")
    return report
