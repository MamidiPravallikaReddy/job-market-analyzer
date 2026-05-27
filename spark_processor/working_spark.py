#!/usr/bin/env python3
"""
Working Spark Streaming Processor for Job Market Trends
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import os
import sys

print("=" * 60)
print("Working Spark Job Market Processor")
print("=" * 60)

# Set environment variables
os.environ['PYSPARK_PYTHON'] = 'python'
os.environ['PYSPARK_DRIVER_PYTHON'] = 'python'

# Create Spark session with minimal configuration
try:
    spark = SparkSession.builder \
        .appName("JobMarketAnalyzer") \
        .config("spark.master", "local[*]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.ui.enabled", "false") \
        .config("spark.sql.streaming.schemaInference", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    print(f"✅ Spark {spark.version} session created successfully!")
    
except Exception as e:
    print(f"❌ Error creating Spark session: {e}")
    sys.exit(1)

# Kafka configuration
KAFKA_SERVER = "localhost:9092"
TOPIC = "job_postings"

print(f"✅ Connecting to Kafka: {KAFKA_SERVER}")
print(f"✅ Topic: {TOPIC}")

# Define schema for incoming data
job_schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("job_id", StringType(), True),
    StructField("title", StringType(), True),
    StructField("skills", ArrayType(StringType()), True),
    StructField("company", StringType(), True),
    StructField("country", StringType(), True)
])

# Read from Kafka
print("🔄 Reading from Kafka stream...")

try:
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_SERVER) \
        .option("subscribe", TOPIC) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    print("✅ Kafka stream connected")
    
    # Parse JSON
    parsed_df = kafka_df \
        .select(from_json(col("value").cast("string"), job_schema).alias("data")) \
        .select("data.*") \
        .filter(col("skills").isNotNull()) \
        .filter(size(col("skills")) > 0)
    
    # Explode skills and count
    skills_df = parsed_df.select(
        explode(col("skills")).alias("skill"),
        col("company"),
        col("country")
    )
    
    # Aggregate counts
    skill_counts = skills_df.groupBy("skill").count().orderBy(col("count").desc())
    
    # Output to console
    query = skill_counts.writeStream \
        .outputMode("complete") \
        .format("console") \
        .trigger(processingTime="10 seconds") \
        .start()
    
    print("\n" + "=" * 60)
    print("🚀 Spark Streaming is RUNNING!")
    print("=" * 60)
    print("Waiting for data from Kafka...")
    print("Skills will appear here every 10 seconds")
    print("Press Ctrl+C to stop\n")
    
    query.awaitTermination()
    
except Exception as e:
    print(f"❌ Error: {e}")
    import traceback
    traceback.print_exc()
