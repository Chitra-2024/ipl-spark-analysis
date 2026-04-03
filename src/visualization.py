import matplotlib.pyplot as plt

def plot_matches_per_season(spark):

    df = spark.sql("""
        SELECT season, COUNT(*) AS matches
        FROM matches
        GROUP BY season
        ORDER BY season
    """)

    pdf = df.toPandas()

    plt.figure()
    plt.bar(pdf['season'], pdf['matches'])
    plt.xlabel("Season")
    plt.ylabel("Number of Matches")
    plt.title("Matches per Season")
    plt.xticks(rotation=45)

    plt.show()

def plot_top_batsmen(spark):

    df = spark.sql("""
        SELECT batter, SUM(batsman_runs) AS total_runs
        FROM deliveries
        GROUP BY batter
        ORDER BY total_runs DESC
        LIMIT 10
    """)

    pdf = df.toPandas()

    plt.figure()
    plt.barh(pdf['batter'], pdf['total_runs'])
    plt.xlabel("Runs")
    plt.ylabel("Batsman")
    plt.title("Top 10 Batsmen")
    
    plt.gca().invert_yaxis()

    plt.show()

def plot_team_win_percentage(spark):

    df = spark.sql("""
        SELECT winner AS team, COUNT(*) AS wins
        FROM matches
        GROUP BY winner
        ORDER BY wins DESC
        LIMIT 10
    """)

    pdf = df.toPandas()

    plt.figure()
    plt.bar(pdf['team'], pdf['wins'])
    plt.xticks(rotation=45)
    plt.xlabel("Team")
    plt.ylabel("Wins")
    plt.title("Top Teams by Wins")

    plt.show()