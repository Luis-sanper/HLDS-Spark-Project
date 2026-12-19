from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

project_dir = Path(__file__).resolve().parent.parent
data_path = project_dir / "data" / "wildfires_prepared.parquet"

spark = (
    SparkSession.builder
    .appName("Extreme Wildfire Analysis")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet(str(data_path))

analysis = (
    df.groupBy("CAUSE_CATEGORY")
    .agg(
        F.count("*").alias("total_fires"),
        F.sum("FIRE_SIZE").alias("total_acres"),

        F.sum(
            F.when(F.col("FIRE_SIZE") > 1000, 1).otherwise(0)
        ).alias("extreme_fires"),

        F.sum(
            F.when(F.col("FIRE_SIZE") > 1000, F.col("FIRE_SIZE"))
             .otherwise(0)
        ).alias("extreme_acres")
    )
)

analysis = (
    analysis
    .withColumn(
        "extreme_fire_percentage",
        F.round(F.col("extreme_fires") / F.col("total_fires") * 100, 2)
    )
    .withColumn(
        "extreme_area_percentage",
        F.round(F.col("extreme_acres") / F.col("total_acres") * 100, 2)
    )
)

analysis.show(truncate=False)

spark.stop()