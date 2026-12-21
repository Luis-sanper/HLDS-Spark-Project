# US Wildfire Analysis using Apache Spark

## Project Overview

This project is developed for the **Handling Large Data Sets** course at VIZJA University.

The objective is to analyze historical wildfire patterns in the United States using Apache Spark, focusing on wildfire causes, temporal trends, geographical distribution, and burned area.

The project will also explore potential relationships between wildfire activity and climate conditions.

## Dataset

**Source:** USDA Forest Service  
**Dataset:** Spatial Wildfire Occurrence Data for the United States (1992–2024), 7th Edition.

- 2,661,383 wildfire records
- 38 attributes
- Geographic, temporal, and fire-related information

Dataset reference: https://doi.org/10.2737/RDS-2013-0009.7

## Technologies

- Python 3.13
- Apache Spark / PySpark
- Spark SQL
- PyArrow and Parquet
- Pyogrio and GeoPandas
- Git and GitHub

## Project Stages

### Report 1 — Data Preparation (November 18, 2026)
- Configure Apache Spark.
- Import and validate the dataset.
- Clean and prepare the data.
- Generate descriptive statistics.
- Document the preparation process.

### Report 2 — Data Analysis (December 23, 2026)
- Implement analytical queries.
- Apply Spark optimization techniques.
- Compare query execution times.
- Interpret the results.

### Report 3 — Visualization (January 14, 2027)
- Create meaningful visualizations.
- Interpret wildfire patterns.
- Present findings, limitations and conclusions.

## Project Status

**Current stage:** Report 2 — Data Analysis and Optimization.

Report 1 has been completed. The original wildfire dataset
was converted to Parquet and prepared for analysis using Spark.

The prepared dataset contains 2,661,383 wildfire records.

### Completed work

- Data import, conversion and preparation.
- Data quality checks and additional validation.
- Analysis of wildfire causes and fire sizes.
- Analysis of historical wildfire trends.
- Analysis of extreme wildfires.
- Investigation of differences in cause reporting.
- Performance experiments using caching and repartitioning.

### Current work

- Final review of performance measurements.
- Verification of reproducibility and dependencies.
- Preparation of Report 2.

## How to Reproduce the Project

### 1. Requirements

The project was developed using:

- Python 3.13
- PySpark 4.3.0
- Java 17
- PyArrow, Pyogrio, GeoPandas and Pandas

Install the required Python packages:

```powershell
python -m pip install pyspark==4.3.0 pyarrow pyogrio geopandas pandas
```

On Windows, compatible Hadoop native utilities may be required. The `HADOOP_HOME` environment variable must point to the Hadoop directory.

### 2. Dataset Preparation

Download the original USDA Forest Service wildfire dataset from:

https://doi.org/10.2737/RDS-2013-0009.7

The conversion script expects the extracted geodatabase at:

```text
data/S_USA.Fire_FPA_FOD_7th_Fires.gdb/S_USA.Fire_FPA_FOD_7th_Fires.gdb/
```

Run the following scripts in order:

```powershell
python src/convert_to_parquet.py
python src/check_data_quality.py
python src/prepare_wildfires.py
```

The prepared dataset contains 2,661,383 wildfire records and 39 columns.

### 3. Geographic Validation

Download the 2024 US Census state boundaries:

https://www2.census.gov/geo/tiger/GENZ2024/shp/cb_2024_us_state_500k.zip

Save the ZIP without extracting it at:

```text
data/boundaries/cb_2024_us_state_500k.zip
```

Then execute:

```powershell
python src/validate_geography.py
```

The validation uses approximate state bounding rectangles expanded by 50 km to identify suspicious coordinates.

The method identified 25 potentially inconsistent locations among 2,661,383 records. State codes are normalized during validation, and no records are automatically removed.

### 4. Data Analysis

Run:

```powershell
python src/analysis_by_cause.py
python src/analysis_by_year.py
python src/analysis_extreme_fires.py
python src/analysis_reporting_quality.py
```

These scripts analyze wildfire causes, burned areas, historical trends, extreme fires and differences in cause reporting across years, states and source systems.

### 5. Spark Optimization

Run:

```powershell
python src/optimization_cache.py
python src/optimization_partitions.py
```

The experiments compare selective caching and different partition configurations. Performance results depend on the execution environment, and optimization overhead is considered when interpreting the results.

### 6. Important Limitations

- Records with unknown ignition causes are not automatically excluded.
- Changes in reporting systems can affect historical comparisons.
- Geographic validation identifies potential anomalies, not necessarily incorrect records.
- Extreme fire sizes are inspected rather than automatically removed.
- The current analysis does not establish a causal relationship between climate change and wildfire activity.

## Notes

Large datasets and local Python environments are excluded from the Git repository. The source dataset can be obtained from the USDA Forest Service.
