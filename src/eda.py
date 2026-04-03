from itertools import count
import pyspark.sql.functions as F

def dataset_overview(matches, deliveries):
    print("Total Matches:", matches.count())
    print("Total Deliveries:", deliveries.count())
    print("Seasons:")
    matches.select('season').distinct().orderBy('season').show()

def per_season(matches):
    matches.groupBy('season').agg(F.count('*').alias('matches')).orderBy('season').show()
    teams=matches.select('season', F.col('team1').alias('team')).union(
        matches.select('season', F.col('team2').alias('team'))
    )
    teams.groupBy('team').agg(F.count('*').alias('Matches Played')).orderBy('Matches Played',ascending=False).show()
    teams.groupBy('season').agg(F.countDistinct('team').alias('total teams')).orderBy('season').show()
    teams

def winners(matches):
    winners_df=matches.select('winner')
    winners_df.groupBy('winner').agg(F.count('*').alias('Matches Won')).orderBy('Matches Won',ascending=False).show()

def toss_impact(matches):
    toss_study=matches.withColumn('toss_and_match_winner',F.when(F.col('toss_winner')==F.col('winner'),'Yes').otherwise('No'))
    toss_study.groupBy('toss_and_match_winner').agg(F.count('*').alias('Count')).show()
    decision_study=toss_study.withColumn('toss_and_match_winner_binary',F.when(F.col('toss_and_match_winner')=='Yes',1))
    decision_study.groupBy('toss_decision').agg(F.count(F.col('toss_and_match_winner_binary')).alias('Won Match')).show()