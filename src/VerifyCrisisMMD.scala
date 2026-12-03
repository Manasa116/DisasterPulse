//> using scala "2.12.18"
//> using dep "org.apache.spark:spark-sql_2.12:3.5.1"

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object VerifyCrisisMMD {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Verify CrisisMMD Full Dataset")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val inputPath =
      "hdfs://localhost:9000/DisasterPulse/processed/crisismmd/full"

    println("=" * 55)
    println("CRISISMMD FULL DATASET VERIFICATION")
    println("=" * 55)

    println("\n===== READING PROCESSED PARQUET =====")

    val df = spark.read.parquet(inputPath)

    println("\n===== SCHEMA =====")
    df.printSchema()

    println("\n===== TOTAL RECORD COUNT =====")
    println(df.count())

    println("\n===== DISASTER TYPE DISTRIBUTION =====")

    df.groupBy("disaster_type")
      .count()
      .orderBy(desc("count"))
      .show(false)

    println("\n===== INFORMATIVE VS NON-INFORMATIVE =====")

    df.groupBy("is_informative")
      .count()
      .orderBy(desc("count"))
      .show(false)

    println("\n===== DAMAGE LABEL AVAILABILITY =====")

    df.groupBy("has_damage_label")
      .count()
      .orderBy(desc("count"))
      .show(false)

    println("\n===== NULL COUNTS =====")

    val nullCounts = df.select(
      df.columns.map { columnName =>
        sum(
          when(
            col(columnName).isNull ||
            trim(col(columnName).cast("string")) === "",
            1
          ).otherwise(0)
        ).alias(columnName)
      }: _*
    )

    nullCounts.show(false)

    println("\n===== HUMANITARIAN CATEGORY DISTRIBUTION =====")

    df.groupBy("text_human")
      .count()
      .orderBy(desc("count"))
      .show(false)

    println("\n===== IMAGE DAMAGE DISTRIBUTION =====")

    df.groupBy("image_damage")
      .count()
      .orderBy(desc("count"))
      .show(false)

    println("\n================================================")
    println("CRISISMMD FULL DATASET VERIFICATION COMPLETED")
    println("================================================")

    spark.stop()
  }
}
