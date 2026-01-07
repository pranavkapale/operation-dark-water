package com.darkwater.analysis

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import com.uber.h3core.H3Core
import scala.collection.JavaConverters._

object RendezvousFinder {
  def getH3CoverUDF = udf(
    (
        startLat: Double,
        startLon: Double,
        endLat: Double,
        endLon: Double,
        timeDiff: Double
    ) => {
      val h3 = H3Core.newInstance()
      val res = 8 // ~0.7km edge length
      val maxSpeedKmh = 30.0
      val searchRadiusKm = (timeDiff * maxSpeedKmh) / 2.0

      val midLat = (startLat + endLat) / 2.0
      val midLon = (startLon + endLon) / 2.0

      // Simple approx: Grid Disk around midpoint. k = radius / edge_length
      val k = math.min((searchRadiusKm / 0.5).toInt, 20)

      val centerH3 = h3.latLngToCell(midLat, midLon, res)
      h3.gridDisk(centerH3, k).asScala.map(_.toLong)
    }
  )

  def findPotentialRendezvous(
      spark: SparkSession,
      gapsDf: DataFrame
  ): DataFrame = {
    import spark.implicits._

    val gapsWithH3 = gapsDf
      .withColumn(
        "search_cells",
        getH3CoverUDF(
          col("start_lat"),
          col("start_lon"),
          col("end_lat"),
          col("end_lon"),
          col("time_diff_hours")
        )
      )
      .withColumn("h3_cell", explode(col("search_cells")))

    // Join Strategy:
    // Two vessels are suspect if they share a "reachable H3 cell" during overlapping "dark windows"
    gapsWithH3
      .as("a")
      .join(
        gapsWithH3.as("b"),
        col("a.h3_cell") === col("b.h3_cell") &&
          col("a.MMSI") < col("b.MMSI") // Unique pairs only
      )
      .filter(
        // Time Overlap Logic: StartA < EndB AND StartB < EndA
        col("a.start_ts") < col("b.end_ts") && col("b.start_ts") < col(
          "a.end_ts"
        )
      )
      .select(
        col("a.MMSI").alias("vessel_1"),
        col("b.MMSI").alias("vessel_2"),
        col("a.h3_cell"),
        col("a.start_ts").alias("v1_start"),
        col("a.end_ts").alias("v1_end"),
        col("b.start_ts").alias("v2_start"),
        col("b.end_ts").alias("v2_end")
      )
      .distinct()
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName("Rendezvous Finder")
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

    val gapsPath = args.lift(0).getOrElse("s3a://darkwater-gold/gaps")
    val rendezvousPath =
      args.lift(1).getOrElse("s3a://darkwater-gold/potential_rendezvous")

    val gapsDf = spark.read.format("delta").load(gapsPath)

    val potentialRendezvous = findPotentialRendezvous(spark, gapsDf)

    potentialRendezvous.write
      .format("delta")
      .mode("overwrite")
      .save(rendezvousPath)

    spark.stop()
  }
}
