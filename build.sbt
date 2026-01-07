name := "OperationDarkWater"

version := "0.1.0"

scalaVersion := "2.12.18"

val sparkVersion = "3.5.0"
val sedonaVersion = "1.5.1"
val deltaVersion = "3.0.0"

libraryDependencies ++= Seq(
  // Core Spark - marked as provided because they are available in the Spark cluster environment
  "org.apache.spark" %% "spark-core" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql" % sparkVersion % "provided",

  // Storage & processing
  "io.delta" %% "delta-spark" % deltaVersion,
  "com.amazonaws" % "aws-java-sdk-bundle" % "1.12.500",
  "org.apache.hadoop" % "hadoop-aws" % "3.3.4",

  // Geospatial
  "org.apache.sedona" %% "sedona-spark-shaded-3.5" % sedonaVersion,
  "org.datasyslab" % "geotools-wrapper" % "1.5.0-28.2",

  // H3 Hexagonal Indexing
  "com.uber" % "h3" % "4.1.1",

  // Testing
  "org.scalatest" %% "scalatest" % "3.2.16" % Test
)

// Important for running Sedona
resolvers += "OSGEO GeoTools" at "https://repo.osgeo.org/repository/release"
resolvers += "Unidata" at "https://artifacts.unidata.ucar.edu/repository/unidata-all"

// Strategy to handle duplicate files in different jars during "sbt assembly"
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "services", _*) => MergeStrategy.concat
  case PathList("META-INF", xs @ _*)        =>
    xs match {
      case "MANIFEST.MF" :: Nil => MergeStrategy.discard
      case "services" :: _      => MergeStrategy.concat
      case _                    => MergeStrategy.discard
    }
  case "reference.conf"          => MergeStrategy.concat
  case x if x.endsWith(".proto") => MergeStrategy.discard
  case x if x.contains("hadoop") => MergeStrategy.first
  case x if x.contains("google") => MergeStrategy.first
  case x if x.contains("apache") => MergeStrategy.first
  case _                         => MergeStrategy.first
}
