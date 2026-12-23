from pathlib import Path
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

project_dir = Path(__file__).resolve().parent.parent
data_path = project_dir / "data" / "wildfires_prepared.parquet"

spark = (
    SparkSession.builder
    .appName("Wildfire Cache Optimization")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet(str(data_path))

def run_analysis(data):
    result = (
        data.groupBy("CAUSE_CATEGORY")
        .agg(
            F.count("*").alias("fire_count"),
            F.sum("FIRE_SIZE").alias("total_acres")
        )
    )
    return result.collect()


# Baseline: repeated queries without cache
print("\nWITHOUT CACHE:")
baseline_times = []

for i in range(10):
    start = time.perf_counter()
    run_analysis(df)
    elapsed = time.perf_counter() - start
    baseline_times.append(elapsed)
    print(f"Run {i + 1}: {elapsed:.3f} seconds")

# Cache: materialize before measuring repeated queries
print("\nPREPARING CACHE:")
start = time.perf_counter()
cached_df = df.select("CAUSE_CATEGORY", "FIRE_SIZE")

cached_df.cache()
cached_df.count()
cache_setup = time.perf_counter() - start
print(f"Cache preparation: {cache_setup:.3f} seconds")

# Measure repeated queries with cache
print("\nWITH CACHE:")
cached_times = []

for i in range(10):
    start = time.perf_counter()
    run_analysis(cached_df)
    elapsed = time.perf_counter() - start
    cached_times.append(elapsed)
    print(f"Run {i + 1}: {elapsed:.3f} seconds")

print("\nCACHE BREAK-EVEN ESTIMATE:")

# Exclude the first execution to reduce cold-start effects
baseline_average = sum(baseline_times[1:]) / len(baseline_times[1:])
cached_average = sum(cached_times[1:]) / len(cached_times[1:])

time_saved = baseline_average - cached_average

print(f"Average without cache: {baseline_average:.3f} seconds")
print(f"Average with cache: {cached_average:.3f} seconds")
print(f"Cache preparation cost: {cache_setup:.3f} seconds")

if time_saved > 0:
    queries_needed = cache_setup / time_saved

    print(f"Average time saved per query: {time_saved:.3f} seconds")
    print(f"Estimated queries to recover cache cost: {queries_needed:.1f}")
else:
    print("Caching did not improve average query time.")

cached_df.unpersist()
spark.stop()