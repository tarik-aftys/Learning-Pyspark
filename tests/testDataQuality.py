import unittest
from pyspark.sql import SparkSession
from projet.taxiAnalyticsSpark.src.cleaning.dataCleaner import cleanTrips

class TestDataQuality(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]")
                     .appName("TaxiTests").config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_duplicate_trip_id_is_removed(self):
        columns = ["tripId", "driverId", "pickupZoneId", "dropoffZoneId", "tripDate",
                   "durationMinutes", "distanceKm", "fareAmount", "tipAmount",
                   "paymentMethod", "tripStatus", "vehicleType"]
        row = (1, 10, 1, 2, "2025-01-01", 10, 3.0, 20.0, 2.0,
               " card ", "completed", "standard")
        result = cleanTrips(self.spark.createDataFrame([row, row], columns))
        self.assertEqual(result.count(), 1)
        self.assertEqual(result.first()["tripStatus"], "Completed")
        self.assertEqual(result.first()["paymentMethod"], "Card")

if __name__ == "__main__":
    unittest.main()
