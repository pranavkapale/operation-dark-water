package com.darkwater.analysis

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.sedona.sql.utils.SedonaSQLRegistrator

object GapDetector {
  def detectGaps(
      spark: SparkSession,
      aisDf: DataFrame,
      gapThresholdHours: Double = 2.0
  ): DataFrame = {
    import spark.implicits._

    val windowSpec = Window.partitionBy("MMSI").orderBy("BaseDateTime")

    // Retrieve previous position and time to calculate deltas
    val dfWithLag = aisDf
      .withColumn("prev_ts", lag("BaseDateTime", 1).over(windowSpec))
      .withColumn("prev_lat", lag("LAT", 1).over(windowSpec))
      .withColumn("prev_lon", lag("LON", 1).over(windowSpec))

    // Detect Gaps & Spoofing
    dfWithLag
      .withColumn(
        "time_diff_hours",
        (unix_timestamp(col("BaseDateTime")) - unix_timestamp(
          col("prev_ts")
        )) / 3600.0
      )
      .filter(col("time_diff_hours") > gapThresholdHours)
      .withColumn("start_lat", col("prev_lat"))
      .withColumn("start_lon", col("prev_lon"))
      .withColumn("end_lat", col("LAT"))
      .withColumn("end_lon", col("LON"))
      .withColumn("start_ts", col("prev_ts"))
      .withColumn("end_ts", col("BaseDateTime"))

      // Sedona Spatial Distance (Meters) converted to KM
      .withColumn(
        "distance_km",
        expr(
          "ST_DistanceSphere(ST_Point(start_lon, start_lat), ST_Point(end_lon, end_lat)) / 1000.0"
        )
      )

      // Spoofing detection: Distance / Time = Implied Speed. If > 60 knots (~111 km/h), likely spoofing.
      .withColumn(
        "implied_speed_kmh",
        col("distance_km") / col("time_diff_hours")
      )
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName("Gap Detector")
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

    SedonaSQLRegistrator.registerAll(spark)

    val inputPath = args.lift(0).getOrElse("s3a://darkwater-silver/ais_delta")
    val outputPath = args.lift(1).getOrElse("s3a://darkwater-gold/gaps")
    val gapThresholdHours = 2.0

    val df = spark.read.format("delta").load(inputPath)

    val dfGaps = detectGaps(spark, df, gapThresholdHours)

    dfGaps.write
      .format("delta")
      .mode("overwrite")
      .save(outputPath)

    spark.stop()
  }
}
