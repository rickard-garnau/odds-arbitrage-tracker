from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.getOrCreate()

window = Window.partitionBy("match_id", "outcome").orderBy(F.col("price").desc())

df_best = (
    spark.table("odds_silver")
    .withColumn("rank", F.row_number().over(window))
    .filter(F.col("rank") == 1)
    .drop("rank")
)

df_gold = (
    df_best
    .withColumn("implied_prob", F.lit(1.0) / F.col("price"))
    .groupBy("match_id", "sport_key", "home_team", "away_team", "commence_time")
    .agg(F.sum("implied_prob").alias("arb_sum"))
    .withColumn("is_arbitrage", F.col("arb_sum") < F.lit(1.0))
    .orderBy("arb_sum")
)

df_gold.write \
    .format("delta") \
        .mode("overwrite") \
            .option("overwriteSchema", "true") \
                .saveAsTable("odds_gold")

arb_ids = spark.table("odds_gold").filter(F.col("is_arbitrage") == True).select("match_id")

df_gold_best_odds = (
    df_best
    .join(arb_ids, on="match_id", how="inner")
    .select("match_id", "home_team", "away_team", "commence_time", "outcome", "price", "bookmaker", "bookmaker_title")
    .orderBy("match_id", "outcome")
)

df_gold_best_odds.write \
    .format("delta") \
        .mode("overwrite") \
            .option("overwriteSchema", "true") \
                .saveAsTable("odds_gold_best_odds")
display(spark.table("odds_gold_best_odds"))
