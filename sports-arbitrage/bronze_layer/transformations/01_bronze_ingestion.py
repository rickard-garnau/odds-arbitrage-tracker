from pyspark.sql import SparkSession
import requests
from datetime import datetime, timezone

spark = SparkSession.builder.getOrCreate()


def get_odds(sport, api_key, regions, markets):
    url = f"https://api.the-odds-api.com/v4/sports/{sport}/odds/?apiKey={api_key}&regions={regions}&markets={markets}"
    try:
        r = requests.get(url)
        r.raise_for_status()
        return r.json()
    except requests.exceptions.RequestException as e:
        print(f"API-anrop misslyckades: {e}")
        return []


def flatten_odds(matches):
    rows = []
    ingested_at = datetime.now(timezone.utc).isoformat()
    for match in matches:
        for bookmaker in match["bookmakers"]:
            for outcome in bookmaker["markets"][0]["outcomes"]:
                rows.append({
                    "match_id": match["id"],
                    "sport_key": match["sport_key"],
                    "commence_time": match["commence_time"],
                    "home_team": match["home_team"],
                    "away_team": match["away_team"],
                    "bookmaker": bookmaker["key"],
                    "bookmaker_title": bookmaker["title"],
                    "last_update": bookmaker["last_update"],
                    "outcome": outcome["name"],
                    "price": outcome["price"],
                    "ingested_at": ingested_at,
                })
    return rows


matches = get_odds("soccer_sweden_allsvenskan", "e23fc492bb04d8abbee100bedd1f2a11", "eu", "h2h")
rows = flatten_odds(matches)

spark.createDataFrame(rows).write \
    .format("delta") \
    .mode("append") \
    .saveAsTable("odds_bronze")

print(f"Sparade {len(rows)} rader")
display(spark.table("odds_bronze"))