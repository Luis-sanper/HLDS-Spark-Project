from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

project_dir = Path(__file__).resolve().parent.parent
data_path = project_dir / "data" / "wildfires_prepared.parquet"

spark = (
    SparkSession.builder
    .appName("Wildfire Reporting Quality")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet(str(data_path))

# Count fires and unknown causes for each year
yearly_quality = (
    df.groupBy("FIRE_YEAR")
    .agg(
        F.count("*").alias("total_fires"),
        F.sum(
            F.when(F.col("CAUSE_CATEGORY") == "Unknown", 1)
             .otherwise(0)
        ).alias("unknown_fires")
    )
    .withColumn(
        "unknown_percentage",
        F.round(
            F.col("unknown_fires") / F.col("total_fires") * 100,
            2
        )
    )
    .orderBy("FIRE_YEAR")
)

yearly_quality.show(40, truncate=False)


# Compare unknown cause percentages between states
state_quality = (
    df.groupBy("STATE")
    .agg(
        F.count("*").alias("total_fires"),
        F.sum(
            F.when(F.col("CAUSE_CATEGORY") == "Unknown", 1)
             .otherwise(0)
        ).alias("unknown_fires")
    )
    .withColumn(
        "unknown_percentage",
        F.round(
            F.col("unknown_fires") / F.col("total_fires") * 100,
            2
        )
    )
    .filter(F.col("total_fires") >= 1000)
    .orderBy(F.desc("unknown_percentage"))
)

print("\nUNKNOWN CAUSES BY STATE:")
state_quality.show(15, truncate=False)


print("\nUNKNOWN CAUSES BY YEAR AND SELECTED STATE:")

state_year_quality = (
    df.filter(F.col("STATE").isin("CA", "VA", "HI"))
    .groupBy("STATE", "FIRE_YEAR")
    .agg(
        F.count("*").alias("total_fires"),
        F.sum(
            F.when(F.col("CAUSE_CATEGORY") == "Unknown", 1)
             .otherwise(0)
        ).alias("unknown_fires")
    )
    .withColumn(
        "unknown_percentage",
        F.round(
            F.col("unknown_fires") / F.col("total_fires") * 100,
            2
        )
    )
    .filter(F.col("FIRE_YEAR").isin(1992, 2000, 2010, 2020, 2024))
    .orderBy("STATE", "FIRE_YEAR")
)

state_year_quality.show(20, truncate=False)

spark.stop()