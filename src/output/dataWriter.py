import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from pathlib import Path

def saveParquet(df, path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    df.write.mode("overwrite").parquet(str(path))

def saveResults(projectRoot, cleanedTrips, driverAnalytics, cityAnalytics, vehicleAnalytics):
    output = Path(projectRoot) / "data" / "processed"
    saveParquet(cleanedTrips, output / "cleanedTrips")
    saveParquet(driverAnalytics, output / "driverAnalytics")
    saveParquet(cityAnalytics, output / "cityAnalytics")
    saveParquet(vehicleAnalytics, output / "vehicleAnalytics")
