# Databricks notebook source
# MAGIC %md
# MAGIC # Betting & Payments Lakehouse (Bronze → Silver → Gold)
# MAGIC Synthetic sportsbook data for ZA / NG / KE / GH on Databricks Free Edition.
# MAGIC
# MAGIC **Setup (once):** run the first cell, upload `betway_synth.zip` to the `raw` volume
# MAGIC (Catalog → workspace → betting → raw → Upload), then run the rest top to bottom.
# MAGIC
# MAGIC | Layer | What happens |
# MAGIC |---|---|
# MAGIC | Bronze | Auto Loader, raw + lineage columns, no business logic |
# MAGIC | Silver | dedupe, validation + quarantine, FX to ZAR, PII masking, SCD2 players, idempotent MERGE |
# MAGIC | Gold | daily GGR, player LTV, retention cohorts, responsible-gambling alerts, DQ summary |

# COMMAND ----------

CATALOG, SCHEMA, VOLUME = "workspace", "betting", "raw"   # default catalog on Free Edition
BASE = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
spark.sql(f"USE {CATALOG}.{SCHEMA}")
print("Upload betway_synth.zip to", BASE)

# COMMAND ----------

# Unzip into the landing zone (skipped if already done)
import os, zipfile
if not os.path.exists(f"{BASE}/landing"):
    with zipfile.ZipFile(f"{BASE}/betway_synth.zip") as z:
        z.extractall(BASE)
print(os.listdir(BASE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Bronze: incremental ingestion with Auto Loader

# COMMAND ----------

from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

def ingest_bronze(name: str):
    """Incrementally load new parquet files from landing/<name> into bronze_<name>."""
    (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", f"{BASE}/_schemas/{name}")
        .load(f"{BASE}/landing/{name}")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .writeStream
        .option("checkpointLocation", f"{BASE}/_checkpoints/bronze_{name}")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(f"bronze_{name}")
        .awaitTermination())

for t in ["bets", "transactions", "players", "player_changes", "fx_rates"]:
    ingest_bronze(t)

for t in ["bets", "transactions", "players", "player_changes", "fx_rates"]:
    print(t, spark.table(f"bronze_{t}").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Silver: clean, validate, quarantine, mask, SCD2

# COMMAND ----------

def upsert(df, table: str, key: str):
    """Idempotent load: re-running never creates duplicates."""
    if not spark.catalog.tableExists(table):
        df.write.format("delta").saveAsTable(table)
        return
    (DeltaTable.forName(spark, table).alias("t")
        .merge(df.alias("s"), f"t.{key} = s.{key}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())

def split_valid_quarantine(df, rules: dict):
    """rules: {reason_name: boolean Column that is True when the row is BAD}."""
    reason = F.concat_ws(",", *[F.when(cond, F.lit(name)) for name, cond in rules.items()])
    flagged = df.withColumn("dq_reason", reason)
    return flagged.filter(F.col("dq_reason") == "").drop("dq_reason"), flagged.filter(F.col("dq_reason") != "")

fx = (spark.table("bronze_fx_rates")
      .select(F.upper("currency").alias("currency"), "rate_to_zar")
      .dropDuplicates(["currency"]))

# COMMAND ----------

# ---- Silver bets -----------------------------------------------------------
latest = Window.partitionBy("bet_id").orderBy(F.col("ingest_ts").desc(), F.col("_ingested_at").desc())
bets = (spark.table("bronze_bets")
        .withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1").drop("_rn")   # dedupe
        .withColumn("currency", F.upper(F.trim("currency")))                            # 'zar' -> 'ZAR'
        .join(F.broadcast(fx), "currency", "left"))

valid, bad = split_valid_quarantine(bets, {
    "stake_missing":      F.col("stake").isNull(),
    "stake_non_positive": F.col("stake") <= 0,
    "odds_invalid":       F.col("odds") < 1.01,
    "unknown_currency":   F.col("rate_to_zar").isNull(),
})

silver_bets = (valid
    .withColumn("stake_zar",  F.round(F.col("stake")  * F.col("rate_to_zar"), 2))
    .withColumn("payout_zar", F.round(F.col("payout") * F.col("rate_to_zar"), 2))
    .withColumn("bet_date", F.to_date("placed_ts"))
    .drop("rate_to_zar"))

upsert(silver_bets, "silver_bets", "bet_id")
bad.write.mode("overwrite").format("delta").saveAsTable("quarantine_bets")
print("silver_bets", spark.table("silver_bets").count(), "| quarantined", spark.table("quarantine_bets").count())

# COMMAND ----------

# ---- Silver transactions ---------------------------------------------------
latest = Window.partitionBy("tx_id").orderBy(F.col("ingest_ts").desc(), F.col("_ingested_at").desc())
tx = (spark.table("bronze_transactions")
      .withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1").drop("_rn")
      .withColumn("currency", F.upper(F.trim("currency")))
      .join(F.broadcast(fx), "currency", "left"))

valid, bad = split_valid_quarantine(tx, {
    "amount_non_positive": F.col("amount") <= 0,
    "unknown_currency":    F.col("rate_to_zar").isNull(),
})
silver_tx = (valid.withColumn("amount_zar", F.round(F.col("amount") * F.col("rate_to_zar"), 2))
                  .withColumn("tx_date", F.to_date("tx_ts")).drop("rate_to_zar"))

upsert(silver_tx, "silver_transactions", "tx_id")
bad.write.mode("overwrite").format("delta").saveAsTable("quarantine_transactions")

# COMMAND ----------

# ---- Silver players: PII masking + SCD Type 2 KYC history -------------------
players = spark.table("bronze_players").dropDuplicates(["player_id"])

(players.select(
    "player_id",
    F.sha2("email", 256).alias("email_hash"),                                         # irreversible
    F.concat(F.substring("phone", 1, 4), F.lit("*****"), F.substring("phone", -2, 2)).alias("phone_masked"),
    "country", "currency", "signup_ts", "birth_date")                                 # names dropped (POPIA)
 .write.mode("overwrite").format("delta").saveAsTable("silver_players"))

initial = players.select("player_id", "kyc_status", F.col("signup_ts").alias("valid_from"))
changes = (spark.table("bronze_player_changes").dropDuplicates(["player_id", "change_ts"])
           .select("player_id", "kyc_status", F.col("change_ts").alias("valid_from")))

w = Window.partitionBy("player_id").orderBy("valid_from")
(initial.unionByName(changes)
    .withColumn("valid_to", F.lead("valid_from").over(w))
    .withColumn("is_current", F.col("valid_to").isNull())
    .write.mode("overwrite").format("delta").saveAsTable("silver_player_kyc_history"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Gold: business-ready tables

# COMMAND ----------

settled = spark.table("silver_bets").filter(F.col("status").isin("won", "lost"))   # void excluded from GGR
pl = spark.table("silver_players").select("player_id", "country", "signup_ts")

# Daily GGR by country and sport
(settled.join(pl.select("player_id", "country"), "player_id")
    .groupBy("bet_date", "country", "sport")
    .agg(F.count("*").alias("bets"),
         F.countDistinct("player_id").alias("active_players"),
         F.round(F.sum("stake_zar"), 2).alias("turnover_zar"),
         F.round(F.sum("payout_zar"), 2).alias("payouts_zar"))
    .withColumn("ggr_zar", F.round(F.col("turnover_zar") - F.col("payouts_zar"), 2))
    .withColumn("hold_pct", F.round(100 * F.col("ggr_zar") / F.col("turnover_zar"), 2))
    .write.mode("overwrite").format("delta").saveAsTable("gold_daily_ggr"))

# COMMAND ----------

# Player value: betting + cashflow, with a VIP tier
b = settled.groupBy("player_id").agg(
    F.count("*").alias("bets"), F.sum("stake_zar").alias("turnover_zar"),
    (F.sum("stake_zar") - F.sum("payout_zar")).alias("ggr_zar"),
    F.countDistinct("bet_date").alias("active_days"), F.max("placed_ts").alias("last_bet_ts"))

t = (spark.table("silver_transactions").filter("status = 'success'").groupBy("player_id").agg(
    F.sum(F.when(F.col("tx_type") == "deposit", F.col("amount_zar"))).alias("deposits_zar"),
    F.sum(F.when(F.col("tx_type") == "withdrawal", F.col("amount_zar"))).alias("withdrawals_zar")))

rank = Window.orderBy("turnover_zar")
(b.join(t, "player_id", "left").join(pl, "player_id")
    .fillna(0, ["deposits_zar", "withdrawals_zar"])
    .withColumn("net_deposit_zar", F.col("deposits_zar") - F.col("withdrawals_zar"))
    .withColumn("pct_rank", F.percent_rank().over(rank))
    .withColumn("tier", F.when(F.col("pct_rank") >= 0.95, "VIP")
                         .when(F.col("pct_rank") >= 0.70, "Regular").otherwise("Casual"))
    .drop("pct_rank")
    .write.mode("overwrite").format("delta").saveAsTable("gold_player_value"))

# COMMAND ----------

# Weekly retention cohorts
(settled.join(pl, "player_id")
    .withColumn("cohort_week", F.date_trunc("week", "signup_ts").cast("date"))
    .withColumn("activity_week", F.date_trunc("week", "placed_ts").cast("date"))
    .withColumn("weeks_since_signup", F.datediff("activity_week", "cohort_week") / 7)
    .filter("weeks_since_signup >= 0")
    .groupBy("cohort_week", "weeks_since_signup")
    .agg(F.countDistinct("player_id").alias("active_players"))
    .write.mode("overwrite").format("delta").saveAsTable("gold_retention_cohorts"))

# COMMAND ----------

# Responsible gambling: flag players whose stakes escalate sharply (possible loss-chasing)
pw = Window.partitionBy("player_id").orderBy("placed_ts")
nw = Window.partitionBy("player_id")
r = (settled.withColumn("rn", F.row_number().over(pw)).withColumn("n", F.count("*").over(nw)))
rg = (r.groupBy("player_id").agg(
        F.max("n").alias("bets"),
        F.avg(F.when(F.col("rn") <= 10, F.col("stake_zar"))).alias("avg_first10_zar"),
        F.avg(F.when(F.col("rn") > F.col("n") - 10, F.col("stake_zar"))).alias("avg_last10_zar"))
      .filter("bets >= 50")
      .withColumn("escalation_ratio", F.round(F.col("avg_last10_zar") / F.col("avg_first10_zar"), 2))
      .withColumn("rg_alert", F.col("escalation_ratio") >= 3))
rg.write.mode("overwrite").format("delta").saveAsTable("gold_rg_alerts")

# Evaluate the rule against the hidden ground truth (only possible because the data is synthetic)
truth = spark.read.parquet(f"{BASE}/ground_truth/chasers.parquet")
ev = rg.join(truth, "player_id", "left").withColumn("is_chaser", F.coalesce("is_chaser", F.lit(False)))
tp = ev.filter("rg_alert AND is_chaser").count()
flagged = ev.filter("rg_alert").count()
actual = truth.count()
print(f"precision={tp/flagged:.2f}  recall={tp/actual:.2f}  (flagged={flagged}, true chasers={actual})")

# COMMAND ----------

# Data-quality summary across both quarantine tables
dq = None
for src, tbl in [("bets", "quarantine_bets"), ("transactions", "quarantine_transactions")]:
    d = (spark.table(tbl).select(F.explode(F.split("dq_reason", ",")).alias("rule"))
         .groupBy("rule").count().withColumn("source", F.lit(src)))
    dq = d if dq is None else dq.unionByName(d)
dq.write.mode("overwrite").format("delta").saveAsTable("gold_dq_summary")
display(dq.orderBy(F.desc("count")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Quality gates (fail the Job if broken)

# COMMAND ----------

sb = spark.table("silver_bets")
assert sb.count() == sb.select("bet_id").distinct().count(), "duplicate bet_id in silver"
assert sb.filter("stake_zar IS NULL OR stake_zar <= 0").count() == 0, "invalid stakes leaked into silver"
assert spark.table("silver_player_kyc_history").filter("is_current").groupBy("player_id").count().filter("count > 1").count() == 0, "multiple current SCD2 rows"

# Platform-wide hold should sit near the ~7% bookmaker margin. (Per day/country/sport groups are
# too small and volatile for a fixed range, so the gate is applied at platform level.)
tot = spark.table("gold_daily_ggr").agg(F.sum("ggr_zar").alias("g"), F.sum("turnover_zar").alias("t")).first()
hold = 100 * tot["g"] / tot["t"]
print(f"Platform hold: {hold:.2f}%")
assert 0 < hold < 15, f"implausible platform hold {hold:.2f}%"

print("All quality gates passed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Next steps
# MAGIC - **Job:** Workflows → Create job → one task running this notebook → schedule daily. Re-running is safe (Auto Loader checkpoints + MERGE).
# MAGIC - **Dashboard:** AI/BI Dashboard on `gold_daily_ggr` (GGR trend by country), `gold_player_value` (tiers), `gold_retention_cohorts` (heatmap), `gold_rg_alerts`.
# MAGIC - **Upgrade path:** rewrite Silver/Gold as Lakeflow Declarative Pipelines with `expect` rules; add liquid clustering on `silver_bets (player_id, bet_date)`.
# MAGIC - **Simulate a new day:** drop a fresh `ingest_date=...` folder into `landing/bets` and re-run; only the new files are processed.
