import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))



def loadData(spark, projectRoot):
    raw = Path(projectRoot) / "data" / "raw"
    def read(name):
        return (spark.read.option("header", True)
                .option("inferSchema", True)
                .csv(str(raw / name)))
    return read("trips.csv"), read("drivers.csv"), read("zones.csv")
