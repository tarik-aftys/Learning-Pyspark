import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

import logging
from pathlib import Path
from pyspark.sql import functions as F

from taxiAnalyticsSpark.src.config.sparkConfig import createSparkSession
from taxiAnalyticsSpark.src.ingestion.dataLoader import loadData
from taxiAnalyticsSpark.src.cleaning.dataCleaner import cleanTrips, cleanDrivers, cleanZones
from taxiAnalyticsSpark.src.transformations.tripTransformer import transformTrips
from taxiAnalyticsSpark.src.analytics.driverAnalytics import buildDriverAnalytics
from taxiAnalyticsSpark.src.analytics.cityAnalytics import buildCityAnalytics
from taxiAnalyticsSpark.src.analytics.vehicleAnalytics import buildVehicleAnalytics
from taxiAnalyticsSpark.src.validation.dataValidator import validateTrips
from taxiAnalyticsSpark.src.output.dataWriter import saveResults

def main():
    projectRoot = Path(__file__).resolve().parents[1]
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logger = logging.getLogger("TaxiAnalyticsSpark")
    spark = createSparkSession()
    try:
        trips, drivers, zones = loadData(spark, projectRoot)
        trips = cleanTrips(trips)
        drivers = cleanDrivers(drivers)
        zones = cleanZones(zones)
        transformed = transformTrips(trips)

        t = transformed.alias("t")
        d = drivers.alias("d")
        pickup = zones.select("zoneId",
            F.col("zoneName").alias("pickupZone"),
            F.col("city").alias("pickupCity")).alias("p")
        dropoff = zones.select("zoneId",
            F.col("zoneName").alias("dropoffZone"),
            F.col("city").alias("dropoffCity")).alias("z")

        enriched = (t.join(d, "driverId", "inner")
                    .join(pickup, t["pickupZoneId"] == pickup["zoneId"], "left")
                    .drop(pickup["zoneId"])
                    .join(dropoff, t["dropoffZoneId"] == dropoff["zoneId"], "left")
                    .drop(dropoff["zoneId"]))

        report = validateTrips(trips, drivers, zones)
        logger.info("Validation report: %s", report)

        driverResult = buildDriverAnalytics(enriched)
        cityResult = buildCityAnalytics(enriched)
        vehicleResult = buildVehicleAnalytics(enriched)
        saveResults(projectRoot, transformed, driverResult, cityResult, vehicleResult)

        driverResult.show(10, truncate=False)
        cityResult.show(truncate=False)
        vehicleResult.show(truncate=False)
        logger.info("Pipeline completed successfully")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
