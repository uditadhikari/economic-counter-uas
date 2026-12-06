package cuas.stream.config

import org.apache.spark.sql.SparkSession

/** Shared SparkSession builder configured for Delta Lake 3.3.x on Spark 3.5.x. */
object SparkSessionFactory {

  def create(config: StreamingConfig): SparkSession = {
    val spark = SparkSession
      .builder()
      .appName(config.appName)
      .master(config.master)
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", config.shufflePartitions.toString)
      .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
      .config("spark.ui.enabled", config.enableSparkUi.toString)
      .config("spark.sql.streaming.schemaInference", "true")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark
  }
}
