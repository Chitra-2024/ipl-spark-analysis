from pyspark.sql.functions import col, when, count

def clean_matches(matches):

    matches_clean=matches.select(
        'id',
        'season',
        'venue',
        'team1',
        'team2',
        'toss_winner',
        'toss_decision',
        'winner'
    )

    for c in ['team1', 'team2', 'toss_winner', 'winner']:
        matches_clean=standardize_names(matches_clean, c)

    return matches_clean

def clean_deliveries(deliveries):
    deliveries_clean=deliveries.select(
        'match_id',
        'inning',
        'batting_team',
        'bowling_team',
        'over',
        'ball',
        'batter',
        'bowler',
        'batsman_runs',
        'total_runs',
        'is_wicket'
    )

    for c in ['batting_team', 'bowling_team']:
        deliveries_clean=standardize_names(deliveries_clean, c)
    
    deliveries_clean=deliveries_clean.filter(col('ball')<=6)
    deliveries_clean=deliveries_clean.filter(col('over')<=20)
    deliveries_clean=deliveries_clean.filter(col('inning')<=2)

    return deliveries_clean

def standardize_names(df, column_name):
    team_mapping = {
        'Delhi Daredevils': 'Delhi Capitals',
        'Rising Pune Supergiant': 'Rising Pune Supergiants',
        'Royal Challengers Bengaluru': 'Royal Challengers Bangalore',
        'Punjab Kings': 'Kings XI Punjab',
        'Pune Warriors': 'Rising Pune Supergiants',
        'Gujarat Lions': 'Gujarat Titans'
    }

    expr=col(column_name)

    for old, new in team_mapping.items():
        expr = when(expr == old, new).otherwise(expr)

    return df.withColumn(column_name, expr)
