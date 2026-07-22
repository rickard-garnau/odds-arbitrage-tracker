from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.getOrCreate()
window = Window.partitionBy("match_id", "bookmaker", "outcome").orderBy(F.col("ingested_at").desc())

df_silver = (
    spark.table("odds_bronze")
    .withColumn("commence_time", F.to_timestamp(F.col("commence_time")))
    .withColumn("last_update", F.to_timestamp(F.col("last_update")))
    .withColumn("ingested_at", F.to_timestamp(F.col("ingested_at")))
    .filter(F.col("commence_time") > F.current_timestamp())
    .filter(F.col("price").isNotNull())
    .withColumn("rank", F.row_number().over(window))
    .filter(F.col("rank") == 1)
    .drop("rank")
)

df_silver.write \
    .format("delta") \
        .mode("overwrite") \
            .option("overwriteSchema", "true") \
                .saveAsTable("odds_silver")

print(f"Silver rows: {spark.table('odds_silver').count()}")
display(spark.table("odds_silver"))