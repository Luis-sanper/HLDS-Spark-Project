from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

project_dir = Path(__file__).resolve().parent.parent
data_path = project_dir / "data" / "wildfires_prepared.parquet"

spark = (
    SparkSession.builder
    .appName("Wildfire Analysis by Year")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet(str(data_path))

analysis = (
    df.groupBy("FIRE_YEAR", "CAUSE_CATEGORY")
    .agg(
        F.count("*").alias("fire_count"),
        F.sum("FIRE_SIZE").alias("total_acres"),
        F.avg("FIRE_SIZE").alias("average_size")
    )
    .orderBy("FIRE_YEAR", "CAUSE_CATEGORY")
)

# Assign each year to a period
period_analysis = analysis.withColumn(
    "PERIOD",
    F.when(F.col("FIRE_YEAR") < 2000, "1992-1999")
     .when(F.col("FIRE_YEAR") < 2010, "2000-2009")
     .when(F.col("FIRE_YEAR") < 2020, "2010-2019")
     .otherwise("2020-2024")
)

# Compare average annual results by period and cause
period_summary = (
    period_analysis.groupBy("PERIOD", "CAUSE_CATEGORY")
    .agg(
        F.round(F.avg("fire_count"), 2).alias("avg_annual_fires"),
        F.round(F.avg("total_acres"), 2).alias("avg_annual_acres")
    )
    .orderBy("PERIOD", "CAUSE_CATEGORY")
)

period_summary.show(20, truncate=False)

year_check = (
    period_analysis.groupBy("PERIOD", "CAUSE_CATEGORY")
    .agg(F.countDistinct("FIRE_YEAR").alias("years"))
    .orderBy("PERIOD", "CAUSE_CATEGORY")
)

year_check.show(20, truncate=False)

# Save aggregated results for Report 3
output_dir = project_dir / "reports" / "aggregated"

print("\nSAVING AGGREGATED RESULTS...")

# Annual statistics by wildfire cause
analysis.coalesce(1).write \
    .mode("overwrite") \
    .option("header", True) \
    .csv(str(output_dir / "yearly_by_cause"))

# Average annual statistics by historical period
period_summary.coalesce(1).write \
    .mode("overwrite") \
    .option("header", True) \
    .csv(str(output_dir / "period_summary"))

print("Aggregated results saved successfully.")

spark.stop()