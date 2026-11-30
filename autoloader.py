
from pyspark.sql import SparkSession, DataFrame, Window

from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import col, row_number
from pyspark.sql.types import IntegerType, TimestampType, DateType

"""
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


#customers

#readStream

"""
readStream options:

format: to enable autoloader, you must select cloudFiles. 

below are used in option()
cloudFiles.option("cloudFiles.format", "json")
cloudFiles.option("schemaLocation", "/location")
inferColumnTypes
schemaHints
fileNotifications
schemaHints:
"""

customers_auto_read = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").
                       option("cloudFiles.fileNotifications", True).
                       option("cloudFiles.SchemaLocation", "../schema/customers").
                       option("cloudFiles.inferColumnTypes", True).
                       load("../data/landing-data/customers")
                       )
customers_auto_read.show()

#writeStream



spark.stop()
