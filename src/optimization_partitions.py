from pathlib import Path
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

project_dir = Path(__file__).resolve().parent.parent
data_path = project_dir / "data" / "wildfires_prepared.parquet"

spark = (
    SparkSession.builder
    .appName("Wildfire Partition Optimization")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet(str(data_path))

# Select only the columns required by our analysis
data = df.select("CAUSE_CATEGORY", "FIRE_SIZE")


def run_analysis(dataset):
    return (
        dataset.groupBy("CAUSE_CATEGORY")
        .agg(
            F.count("*").alias("fire_count"),
            F.sum("FIRE_SIZE").alias("total_acres")
        )
        .collect()
    )


# Warm up Spark before measurements
run_analysis(data)

print("\nORIGINAL DATA:")
print("Partitions:", data.rdd.getNumPartitions())

print("\nBASELINE WITHOUT REPARTITION:")

baseline_times = []

for i in range(5):

    start = time.perf_counter()

    run_analysis(data)

    elapsed = time.perf_counter() - start
    baseline_times.append(elapsed)

    print(f"Run {i + 1}: {elapsed:.3f} seconds")

print(
    f"Baseline average: {sum(baseline_times) / len(baseline_times):.3f} seconds"
)


# Test different partition counts
for num_partitions in [2, 4, 8]:

    print(f"\nTESTING {num_partitions} PARTITIONS:")

    times = []

    for i in range(5):

        start = time.perf_counter()

        partitioned = data.repartition(num_partitions)
        run_analysis(partitioned)

        elapsed = time.perf_counter() - start
        times.append(elapsed)

        print(f"Run {i + 1}: {elapsed:.3f} seconds")

    average = sum(times) / len(times)

    baseline_average = sum(baseline_times) / len(baseline_times)

    difference = (
        (average - baseline_average) / baseline_average
    ) * 100

    print(f"Average: {average:.3f} seconds")
    print(f"Difference vs baseline: {difference:+.2f}%")

    if difference > 0:
        print("Repartitioning was slower than the baseline.")
    elif difference < 0:
        print("Repartitioning improved execution time.")
    else:
        print("Execution time was unchanged.")


spark.stop()