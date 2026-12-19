from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

project_dir = Path(__file__).resolve().parent.parent
data_path = project_dir / "data" / "wildfires_prepared.parquet"

spark = (
    SparkSession.builder
    .appName("Wildfire Analysis by Cause")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet(str(data_path))

print("Total records:", df.count())

analysis = df.groupBy("CAUSE_CATEGORY").agg(
    F.count("*").alias("fire_count"),
    F.sum("FIRE_SIZE").alias("total_acres"),
    F.avg("FIRE_SIZE").alias("average_size"),
    F.percentile_approx("FIRE_SIZE", 0.5).alias("median_size"),
    F.sum(F.when(F.col("FIRE_SIZE") > 100, 1).otherwise(0)).alias("large_fires")
)

analysis = analysis.withColumn(
    "large_fire_percentage",
    F.round(
        F.col("large_fires") / F.col("fire_count") * 100,
        2
    )
)

analysis.show(truncate=False)