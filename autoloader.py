
from pyspark.sql import SparkSession, DataFrame, Window

from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import col, row_number
from pyspark.sql.types import IntegerType, TimestampType, DateType

builder = (
    SparkSession.builder.appName("etl-project-local")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    .config("spark.master", "local[*]")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()

"""
transforming data in silver layer:

removing null, keeping the latest data (deduplication)

changing data to the right datatype
"""


#customers



spark.stop()