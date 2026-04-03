from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count  
from data_cleaning import clean_matches, clean_deliveries
from eda import dataset_overview, per_season, winners, toss_impact
from sql_analysis import run_sql_analysis
from visualization import plot_matches_per_season, plot_top_batsmen, plot_team_win_percentage

spark = SparkSession.builder \
    .appName("IPL Analysis") \
    .master("local[*]") \
    .config("spark.driver.host", "127.0.0.1") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

matches=spark.read.csv('../data/matches.csv',header=True,inferSchema=True)
deliveries=spark.read.csv('../data/deliveries.csv',header=True,inferSchema=True)

deliveries_clean=clean_deliveries(deliveries)
matches_clean=clean_matches(matches)

#matches_clean.select(
#    [count(when(col(c).isNull(), c)).alias(c) for c in matches_clean.columns]
#).show()

#deliveries_clean.select(
#    [count(when(col(c).isNull(), c)).alias(c) for c in deliveries_clean.columns]
#).show()

dataset_overview(matches_clean, deliveries_clean)
per_season(matches_clean)
winners(matches_clean)
toss_impact(matches_clean)  
run_sql_analysis(spark, matches_clean, deliveries_clean)
plot_matches_per_season(spark)
plot_top_batsmen(spark)
plot_team_win_percentage(spark)

spark.stop()