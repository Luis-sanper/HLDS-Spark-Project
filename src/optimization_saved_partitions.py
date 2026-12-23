from pathlib import Path
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

project_dir = Path(__file__).resolve().parent.parent

original_path = project_dir / "data" / "wildfires_prepared.parquet"
experiment_dir = project_dir / "data" / "partition_experiments"

spark = (
    SparkSession.builder
    .appName("Wildfire Saved Partition Experiment")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet(str(original_path))

# Use the same columns and query in every experiment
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


def measure(dataset, repetitions=5):
    # Warm-up
    run_analysis(dataset)

    times = []

    for i in range(repetitions):
        start = time.perf_counter()
        run_analysis(dataset)
        elapsed = time.perf_counter() - start

        times.append(elapsed)

    return sum(times) / len(times)


# Original dataset
print("\nORIGINAL DATASET:")

original_average = measure(data)

print(f"Average execution time: {original_average:.3f} seconds")


# Test saved versions with different partition counts
for num_partitions in [2, 4, 8]:

    print(f"\nSAVED DATASET WITH {num_partitions} PARTITIONS:")

    output_path = experiment_dir / f"partitions_{num_partitions}"

    # Measure one-time preparation and saving
    start = time.perf_counter()

    data.repartition(num_partitions) \
        .write.mode("overwrite") \
        .parquet(str(output_path))

    preparation_time = time.perf_counter() - start

    # Load the saved version
    saved_data = spark.read.parquet(str(output_path))

    # Measure repeated queries
    average = measure(saved_data)

    difference = (
        (average - original_average) / original_average
    ) * 100

    print(f"Preparation time: {preparation_time:.3f} seconds")
    print(f"Average query time: {average:.3f} seconds")
    print(f"Difference vs original: {difference:+.2f}%")

    if difference < 0:
        print("Saved partitioning improved query performance.")
    else:
        print("Saved partitioning did not improve query performance.")


spark.stop()