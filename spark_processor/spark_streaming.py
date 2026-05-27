#!/usr/bin/env python3
"""
Spark Streaming Processor for Job Market Trends
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import os
import sys
from loguru import logger

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.kafka_config import KAFKA_BOOTSTRAP_SERVERS, JOB_TOPIC

class JobMarketProcessor:
    def __init__(self):
        self.spark = self.create_spark_session()
        self.setup_schema()
    
    def create_spark_session(self):
        spark = SparkSession.builder \
            .appName("JobMarketAnalyzer") \
            .config("spark.sql.streaming.schemaInference", "true") \
            .config("spark.sql.shuffle.partitions", "4") \
            .master("local[*]") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("WARN")
        logger.info("✅ Spark session created")
        return spark
    
    def setup_schema(self):
        self.job_schema = StructType([
            StructField("event_id", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField("job_id", StringType(), True),
            StructField("title", StringType(), True),
            StructField("skills", ArrayType(StringType()), True),
            StructField("company", StringType(), True),
            StructField("location", StringType(), True),
            StructField("country", StringType(), True),
            StructField("seniority", StringType(), True),
            StructField("source", StringType(), True)
        ])
    
    def process_stream(self):
        # Read from Kafka
        kafka_df = self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
            .option("subscribe", JOB_TOPIC) \
            .option("startingOffsets", "latest") \
            .load()
        
        # Parse JSON
        parsed_df = kafka_df \
            .select(from_json(col("value").cast("string"), self.job_schema).alias("data")) \
            .select("data.*") \
            .filter(col("skills").isNotNull()) \
            .filter(size(col("skills")) > 0) \
            .withColumn("timestamp_ts", to_timestamp(col("timestamp")))
        
        # Explode skills and calculate trends
        skills_df = parsed_df.select(
            col("timestamp_ts"),
            explode(col("skills")).alias("skill"),
            col("company"),
            col("country")
        )
        
        # 5-minute sliding window trends
        trending = skills_df \
            .withWatermark("timestamp_ts", "2 minutes") \
            .groupBy(
                window(col("timestamp_ts"), "5 minutes", "1 minute"),
                col("skill")
            ) \
            .agg(
                count("*").alias("mention_count"),
                countDistinct("company").alias("unique_companies")
            ) \
            .withColumn("window_end", col("window.end"))
        
        # Rank skills
        ranked = trending \
            .withColumn("rank", row_number().over(
                Window.partitionBy("window").orderBy(col("mention_count").desc())
            )) \
            .filter(col("rank") <= 10)
        
        # Write to memory for dashboard
        query = ranked.writeStream \
            .outputMode("update") \
            .format("memory") \
            .queryName("trending_skills") \
            .trigger(processingTime="5 seconds") \
            .start()
        
        logger.info("✅ Streaming started")
        self.spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    logger.remove()
    logger.add(sys.stdout, format="<green>{time:HH:mm:ss}</green> | <level>{level}</level> | <cyan>{message}</cyan>", level="INFO")
    
    processor = JobMarketProcessor()
    processor.process_stream()