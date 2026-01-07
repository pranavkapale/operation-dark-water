package com.darkwater.analysis

import org.apache.spark.sql.SparkSession
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.sql.Timestamp
import org.apache.sedona.sql.utils.SedonaSQLRegistrator

class ProcessingSpec extends AnyFlatSpec with Matchers {

  lazy val spark: SparkSession = SparkSession
    .builder()
    .appName("DarkWaterTest")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
      "spark.sql.catalog.spark_catalog",
      "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .getOrCreate()

  SedonaSQLRegistrator.registerAll(spark)
  import spark.implicits._

  "GapDetector" should "detect gaps larger than threshold" in {
    val data = Seq(
      ("ship1", Timestamp.valueOf("2024-01-01 10:00:00"), 10.0, 10.0),
      (
        "ship1",
        Timestamp.valueOf("2024-01-01 13:00:00"),
        10.1,
        10.1
      ) // 3 hour gap
    ).toDF("MMSI", "BaseDateTime", "LAT", "LON")

    val gaps = GapDetector.detectGaps(spark, data, gapThresholdHours = 2.0)

    gaps.count() shouldBe 1
    gaps.select("time_diff_hours").as[Double].head() shouldBe 3.0
  }

  it should "not detect small gaps" in {
    val data = Seq(
      ("ship2", Timestamp.valueOf("2024-01-01 10:00:00"), 20.0, 20.0),
      (
        "ship2",
        Timestamp.valueOf("2024-01-01 11:00:00"),
        20.1,
        20.1
      ) // 1 hour gap
    ).toDF("MMSI", "BaseDateTime", "LAT", "LON")

    val gaps = GapDetector.detectGaps(spark, data, gapThresholdHours = 2.0)

    gaps.count() shouldBe 0
  }

  "RendezvousFinder" should "identify overlapping dark windows in same area" in {
    // Two ships dark at same time, same location
    val gapsData = Seq(
      (
        "shipA",
        10.0,
        10.0,
        10.0,
        10.0,
        Timestamp.valueOf("2024-01-01 12:00:00"),
        Timestamp.valueOf("2024-01-01 14:00:00"),
        2.0
      ),
      (
        "shipB",
        10.0,
        10.0,
        10.0,
        10.0,
        Timestamp.valueOf("2024-01-01 12:30:00"),
        Timestamp.valueOf("2024-01-01 13:30:00"),
        1.0
      )
    ).toDF(
      "MMSI",
      "start_lat",
      "start_lon",
      "end_lat",
      "end_lon",
      "start_ts",
      "end_ts",
      "time_diff_hours"
    )

    val rendezvous = RendezvousFinder.findPotentialRendezvous(spark, gapsData)

    rendezvous.count() shouldBe 1
    val result = rendezvous.head()
    result.getAs[String]("vessel_1") shouldBe "shipA"
    result.getAs[String]("vessel_2") shouldBe "shipB"
  }

  it should "ignore ships far apart" in {
    // Two ships dark at same time, far apart
    val gapsData = Seq(
      (
        "shipX",
        10.0,
        10.0,
        10.0,
        10.0,
        Timestamp.valueOf("2024-01-01 12:00:00"),
        Timestamp.valueOf("2024-01-01 14:00:00"),
        2.0
      ),
      (
        "shipY",
        50.0,
        50.0,
        50.0,
        50.0,
        Timestamp.valueOf("2024-01-01 12:30:00"),
        Timestamp.valueOf("2024-01-01 13:30:00"),
        1.0
      )
    ).toDF(
      "MMSI",
      "start_lat",
      "start_lon",
      "end_lat",
      "end_lon",
      "start_ts",
      "end_ts",
      "time_diff_hours"
    )

    val rendezvous = RendezvousFinder.findPotentialRendezvous(spark, gapsData)

    rendezvous.count() shouldBe 0
  }
}
