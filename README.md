# odds-arbitrage-tracker

Detects arbitrage opportunities in sports betting odds across bookmakers.

## Stack
Python, PySpark, Databricks, Delta Lake, The Odds API

## Pipeline
Bronze → ingests raw odds from API  
Silver → deduplicates, casts types, filters expired matches  
Gold → calculates arbitrage sum per match, surfaces best odds per outcome
