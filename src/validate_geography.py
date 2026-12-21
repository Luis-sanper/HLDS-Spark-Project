from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pathlib import Path
import geopandas as gpd

project_dir = Path(__file__).resolve().parent.parent

boundaries_path = (
    project_dir
    / "data"
    / "boundaries"
    / "cb_2024_us_state_500k.zip"
)

states = gpd.read_file(boundaries_path)

print("Number of geographic regions:", len(states))

print("\nAvailable columns:")
print(states.columns.tolist())

print("\nSample states:")
print(states[["STUSPS", "NAME"]].head(10))


# Convert geographic boundaries to latitude and longitude
states = states.to_crs("EPSG:4326")

# Calculate the bounding rectangle for each state
bounds = states[["STUSPS", "NAME"]].copy()

bounds[["min_lon", "min_lat", "max_lon", "max_lat"]] = (
    states.bounds
)

print("\nSTATE GEOGRAPHIC BOUNDS:")

print(
    bounds[bounds["STUSPS"].isin(["CA", "TX", "FL", "NY"])]
    .to_string(index=False)
)


import math

margin_km = 50

# Convert 50 km to approximate latitude degrees
lat_margin = margin_km / 111.0

# Calculate longitude margin for each state
bounds["lat_margin"] = lat_margin

bounds["lon_margin"] = bounds.apply(
    lambda row: margin_km / (
        111.0 * math.cos(
            math.radians((row["min_lat"] + row["max_lat"]) / 2)
        )
    ),
    axis=1
)

# Expand each state's geographic rectangle
bounds["min_lat"] -= bounds["lat_margin"]
bounds["max_lat"] += bounds["lat_margin"]

bounds["min_lon"] -= bounds["lon_margin"]
bounds["max_lon"] += bounds["lon_margin"]

print("\nEXPANDED GEOGRAPHIC BOUNDS:")

print(
    bounds[bounds["STUSPS"].isin(["CA", "TX", "FL", "NY"])]
    [["STUSPS", "min_lon", "min_lat", "max_lon", "max_lat"]]
    .to_string(index=False)
)


# Create Spark session
spark = (
    SparkSession.builder
    .appName("Wildfire Geographic Validation")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Load original wildfire dataset
data_path = project_dir / "data" / "wildfires.parquet"
fires = spark.read.parquet(str(data_path))

# Convert state boundaries to a Spark DataFrame
bounds_spark = spark.createDataFrame(
    bounds[["STUSPS", "min_lon", "min_lat", "max_lon", "max_lat"]]
)

# Match each fire with the boundaries of its state
joined = fires.join(
    F.broadcast(bounds_spark),
F.upper(F.trim(fires["STATE"])) == bounds_spark["STUSPS"],    "left"
)

# Identify fires outside the permitted rectangle
invalid = joined.filter(
    F.col("STUSPS").isNotNull() &
    (
        (F.col("LATITUDE") < F.col("min_lat")) |
        (F.col("LATITUDE") > F.col("max_lat")) |
        (F.col("LONGITUDE") < F.col("min_lon")) |
        (F.col("LONGITUDE") > F.col("max_lon"))
    )
)

print("\nGEOGRAPHIC VALIDATION RESULTS:")
print("Total fires:", fires.count())
print("Fires outside state bounds:", invalid.count())

print("\nSUSPICIOUS RECORDS BY STATE:")
invalid.groupBy("STATE") \
    .count() \
    .orderBy(F.desc("count")) \
    .show(20, truncate=False)

print("\nSAMPLE SUSPICIOUS RECORDS:")
invalid.select(
    "FOD_ID", "STATE", "LATITUDE", "LONGITUDE"
).show(10, truncate=False)



print("\nSTATES WITHOUT MATCHING BOUNDARIES:")

unmatched = joined.filter(
    F.col("STUSPS").isNull()
)

print("Unmatched records:", unmatched.count())

unmatched.groupBy("STATE") \
    .count() \
    .orderBy(F.desc("count")) \
    .show(20, truncate=False)

print("\nUNMATCHED RECORD DETAILS:")

unmatched.select(
    "FOD_ID", "STATE", "LATITUDE", "LONGITUDE"
).show(truncate=False)

spark.stop()