import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

sfOptions = {
    "sfURL": "x//////.us-east-1.snowflakecomputing.com",
    "sfUser": "admin",
    "sfDatabase": "HACKATHON_DB",
    "sfSchema": "PUBLIC",
    "sfWarehouse": "COMPUTE_WH",
    "sfRole": "ACCOUNTADMIN"
}
s3_path = "s3://data-hackathon-smit-huzaifa/raw/yahoofinance/"

# Spark Setup
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# Read S3
df = spark.read.option("recursiveFileLookup", "true").json(s3_path)


df.write \
    .format("net.snowflake.spark.snowflake") \
    .options(**sfOptions) \
    .option("dbtable", "YAHOO_FINANCE_DATA") \
    .mode("append") \
    .save()