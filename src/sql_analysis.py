from pyspark.sql import functions as F

def run_sql_analysis(spark, matches, deliveries):
    matches.createOrReplaceTempView("matches")
    deliveries.createOrReplaceTempView("deliveries")

    print("\nMatches per Season")
    spark.sql("""
        SELECT season, COUNT(*) AS matches
        FROM matches
        GROUP BY season
        ORDER BY season
    """).show()

    print("\nMatches Won by Each Team")
    spark.sql("""
        SELECT winner, COUNT(*) AS wins
        FROM matches
        WHERE winner IS NOT NULL
        GROUP BY winner
        ORDER BY wins DESC
    """).show()

    print("\nToss Decision Impact")
    spark.sql("""
        SELECT toss_decision,
               COUNT(*) AS total_matches,
               SUM(CASE WHEN toss_winner = winner THEN 1 ELSE 0 END) AS toss_win_match_win
        FROM matches
        GROUP BY toss_decision
    """).show()

    print("\nTop Run Scorers")
    spark.sql("""
        SELECT batter, SUM(batsman_runs) AS total_runs
        FROM deliveries
        GROUP BY batter
        ORDER BY total_runs DESC
        LIMIT 10
    """).show()

    print("\nTop Wicket Takers")
    spark.sql("""
        SELECT bowler, COUNT(*) AS wickets
        FROM deliveries
        WHERE is_wicket = 1
        GROUP BY bowler
        ORDER BY wickets DESC
        LIMIT 10
    """).show()

    print("\nRuns per Over")
    spark.sql("""
        SELECT over, AVG(total_runs) AS avg_runs
        FROM deliveries
        GROUP BY over
        ORDER BY over
    """).show()

    print("\nHighest Scoring Matches")
    spark.sql("""
        SELECT d.match_id, SUM(d.total_runs) AS total_runs
        FROM deliveries d
        GROUP BY d.match_id
        ORDER BY total_runs DESC
        LIMIT 10
    """).show()

    print("\nDeath Overs (16-20)")
    spark.sql("""
        SELECT batting_team, SUM(total_runs) AS runs
        FROM deliveries
        WHERE over BETWEEN 16 AND 20
        GROUP BY batting_team
        ORDER BY runs DESC
    """).show()

    print("\nPowerplay (1-6)")
    spark.sql("""
        SELECT batting_team, SUM(total_runs) AS runs
        FROM deliveries
        WHERE over BETWEEN 1 AND 6
        GROUP BY batting_team
        ORDER BY runs DESC
    """).show()

    print("\nWin % of Teams")

    teams_played = spark.sql("""
        SELECT team, COUNT(*) AS matches
        FROM (
            SELECT team1 AS team FROM matches
            UNION ALL
            SELECT team2 AS team FROM matches
        )
        GROUP BY team
    """)

    team_wins = spark.sql("""
        SELECT winner AS team, COUNT(*) AS wins
        FROM matches
        WHERE winner IS NOT NULL
        GROUP BY winner
    """)

    result = teams_played.join(team_wins, on="team", how="left") \
        .fillna(0) \
        .withColumn("win_percentage", (F.col("wins") / F.col("matches")) * 100)

    result.orderBy(F.col("win_percentage").desc()).show()

    print("\nTop Batsman per Season")

    top_batsmen = spark.sql("""
        SELECT season, batter, total_runs
        FROM (
            SELECT m.season,
                d.batter,
                SUM(d.batsman_runs) AS total_runs,
                RANK() OVER (PARTITION BY m.season ORDER BY SUM(d.batsman_runs) DESC) AS rank
            FROM deliveries d
            JOIN matches m
            ON d.match_id = m.id
            GROUP BY m.season, d.batter
        ) t
        WHERE rank = 1
        ORDER BY season
    """)

    top_batsmen.show()

    print("\nVenue Analysis (Avg Runs per Match)")

    venue_analysis = spark.sql("""
        SELECT m.venue, AVG(match_runs) AS avg_runs
        FROM (
            SELECT d.match_id, SUM(d.total_runs) AS match_runs
            FROM deliveries d
            GROUP BY d.match_id
        ) match_totals
        JOIN matches m
        ON match_totals.match_id = m.id
        GROUP BY m.venue
        ORDER BY avg_runs DESC
    """)

    venue_analysis.show()