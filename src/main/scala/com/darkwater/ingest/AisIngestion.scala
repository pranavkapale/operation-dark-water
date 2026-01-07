package com.darkwater.ingest

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object AisIngestion {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName("AIS Ingestion")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
      )
      // MinIO / S3A Configuration
      .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
      .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
      .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
      .config("spark.hadoop.fs.s3a.path.style.access", "true")
      .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
      )
      .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
      )
      .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
      .getOrCreate()

    // Default paths for local docker environment
    val rawPath = args.lift(0).getOrElse("s3a://darkwater-raw/ais/*.csv")
    val outputPath = args.lift(1).getOrElse("s3a://darkwater-silver/ais_delta")

    // Define Schema (based on NOAA Marine Cadastre)
    val aisSchema = StructType(
      Seq(
        StructField("MMSI", StringType, true),
        StructField("BaseDateTime", TimestampType, true),
        StructField("LAT", DoubleType, true),
        StructField("LON", DoubleType, true),
        StructField("SOG", DoubleType, true),
        StructField("COG", DoubleType, true),
        StructField("Heading", DoubleType, true),
        StructField("VesselName", StringType, true),
        StructField("IMO", StringType, true),
        StructField("CallSign", StringType, true),
        StructField("VesselType", StringType, true),
        StructField("Status", StringType, true),
        StructField("Length", DoubleType, true),
        StructField("Width", DoubleType, true),
        StructField("Draft", DoubleType, true),
        StructField("Cargo", StringType, true),
        StructField("TransceiverClass", StringType, true)
      )
    )

    // Read Logic
    val rawDf = spark.read
      .option("header", "true")
      .schema(aisSchema)
      .csv(rawPath)

    // Clean & Transform Logic
    val cleanDf = rawDf
      .filter(
        col("LAT").between(-90, 90) && col("LON").between(-180, 180)
      ) // Valid Coordinates
      .filter(col("MMSI").isNotNull)
      .withColumn("date_part", to_date(col("BaseDateTime")))

    // Write to Delta
    cleanDf.write
      .format("delta")
      .mode("append")
      .partitionBy("date_part")
      .save(outputPath)

    spark.stop()
  }
}
