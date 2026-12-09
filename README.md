[README.md](https://github.com/user-attachments/files/36082248/README.md)
# Betting & Payments Lakehouse on Databricks

An end-to-end data engineering project that builds a **medallion (Bronze → Silver → Gold) lakehouse** for an online sportsbook operating in **South Africa, Nigeria, Kenya and Ghana**. It runs entirely on **free tools**: Google Colab for data generation and Databricks Free Edition for the pipeline.

All data is **synthetic**. No real operator or customer data is used.

---

## Why this project

Online betting operators sit on high-volume, messy, regulated data: bets, deposits, withdrawals, KYC records and player behaviour across multiple currencies. This project shows how I would turn that raw data into trusted, business-ready tables, with data quality, privacy and responsible gambling built in rather than bolted on.

**Business questions the Gold layer answers**

| Question | Gold table |
|---|---|
| How much revenue (GGR) do we make per day, country and sport? | `gold_daily_ggr` |
| Who are our most valuable players, and how do deposits compare to withdrawals? | `gold_player_value` |
| Do players stay active after signing up? | `gold_retention_cohorts` |
| Which players show risky betting behaviour? | `gold_rg_alerts` |
| How clean is the incoming data? | `gold_dq_summary` |

---

## Architecture

```mermaid
flowchart LR
    A[Colab<br/>synthetic data generator] -->|betway_synth.zip| B[(Unity Catalog Volume<br/>landing zone)]
    B -->|Auto Loader<br/>incremental| C[Bronze<br/>raw + lineage]
    C -->|dedupe, validate,<br/>FX to ZAR, mask PII,<br/>SCD2, MERGE| D[Silver<br/>clean + conformed]
    C -.->|bad rows| Q[Quarantine tables]
    D --> E[Gold<br/>GGR, LTV, retention,<br/>RG alerts, DQ summary]
    E --> F[AI/BI Dashboard]
```

| Layer | Purpose | Tables |
|---|---|---|
| **Landing** | Raw parquet files, partitioned by `ingest_date` | volume: `landing/` |
| **Bronze** | Faithful copy of the source plus lineage (`_source_file`, `_ingested_at`) | `bronze_bets`, `bronze_transactions`, `bronze_players`, `bronze_player_changes`, `bronze_fx_rates` |
| **Silver** | Deduplicated, validated, typed, currency-normalised, PII-masked | `silver_bets`, `silver_transactions`, `silver_players`, `silver_player_kyc_history`, `quarantine_bets`, `quarantine_transactions` |
| **Gold** | Aggregates for analytics and decisions | `gold_daily_ggr`, `gold_player_value`, `gold_retention_cohorts`, `gold_rg_alerts`, `gold_dq_summary` |

---

## The synthetic data

`generate_betting_data.py` creates, by default, **50k players, about 2M bets and about 400k transactions** over 60 days.

| Table | Key fields |
|---|---|
| `players` | player_id, country, currency, signup_ts, birth_date, kyc_status, name, email, phone (PII) |
| `player_changes` | player_id, new kyc_status, change_ts (for SCD2) |
| `bets` | bet_id, player_id, sport, league, market, odds, stake, currency, status, payout, placed_ts, settled_ts |
| `transactions` | tx_id, player_id, deposit/withdrawal, method (card, EFT, M-Pesa, MTN MoMo, etc.), amount, currency, status |
| `fx_rates` | currency to ZAR (rough, fixed, synthetic) |

**Realism built in**
- Heavy-tailed player activity: a few players bet a lot, most bet a little.
- Evening betting peak and a roughly 7% bookmaker margin on odds.
- Local payment methods per country and local-currency stakes.

**Deliberately messy** (so the pipeline has real work to do)
- About 2% duplicate bets and 1% duplicate transactions
- Late-arriving events (1 to 3 days after they happened)
- Missing stakes, negative stakes and impossible odds
- Inconsistent currency casing (`zar` vs `ZAR`)
- KYC status changes over time

**Hidden ground truth:** about 1.5% of players are "loss-chasers" whose stakes escalate as they bet. Their IDs are saved separately so the responsible-gambling rule can be scored.

---

## Results from the full run

Numbers from running the whole pipeline on the default dataset (50,000 players, about 2M bets, about 400k transactions):

| Check | Result |
|---|---|
| Raw bets generated (including duplicates) | 2,040,000 |
| Unique bets after deduplication | 2,000,000 (40,000 duplicates removed) |
| Bets quarantined for failing validation | 29,817 (about 1.5% of unique bets) |
| Clean bets in `silver_bets` | 1,970,183 |
| Quarantine reasons | missing stake 19,842, non-positive stake 5,938, invalid odds 4,037 |
| Platform-wide hold (GGR / turnover) | **6.95%**, matching the roughly 7% margin built into the odds |
| Quality gates | all passed |

The 6.95% hold is an end-to-end check: if deduplication, validation, currency conversion or the GGR logic were wrong, it would drift away from the margin used to generate the data.

---

## Key engineering decisions

**Incremental ingestion (Auto Loader).** New files are picked up automatically using checkpoints, so adding a new `ingest_date` folder and re-running processes only the new data.

**Idempotent loads (MERGE).** Silver bets and transactions are upserted on their business keys, so re-running the job never creates duplicates.

**Data quality with quarantine.** Rows that break a rule are routed to quarantine tables with a reason (`stake_missing`, `stake_non_positive`, `odds_invalid`, `unknown_currency`, `amount_non_positive`) instead of being silently dropped or breaking the pipeline. A `gold_dq_summary` table counts failures per rule.

**Currency normalisation.** All money is converted to ZAR (`stake_zar`, `payout_zar`, `amount_zar`) so revenue can be compared across countries.

**Privacy by design.** Names are dropped, emails are SHA-256 hashed and phone numbers are partially masked in Silver, a pattern aligned with POPIA expectations for personal data.

**SCD Type 2 for KYC.** `silver_player_kyc_history` keeps every KYC status a player has had, with `valid_from`, `valid_to` and `is_current`, so analysis can be done "as at" any date.

**Correct GGR.** GGR is turnover minus payouts on settled bets (won and lost). Void bets are excluded.

**Quality gates.** The notebook ends with assertions (no duplicate bet IDs, no invalid stakes in Silver, one current SCD2 row per player, platform-wide hold near the expected ~7% margin). If any fails, the Job fails. The hold check is applied platform-wide on purpose: my first version checked every day/country/sport group, and small groups (for example Ghana rugby on a single day, about 100 bets) swing between roughly -80% and +70% purely by chance, so it raised false alarms.

---

## Responsible gambling alerts

For players with at least 50 settled bets, the pipeline compares the average stake of their **last 10 bets** with their **first 10 bets**. An escalation ratio of **3x or more** raises an alert (a simple signal for possible loss-chasing).

Because the data is synthetic, the rule can be evaluated against the hidden ground truth. The notebook prints precision and recall for each run.

**Results on the full run (50,000 players, 750 hidden loss-chasers):**

| Metric | Result |
|---|---|
| Players eligible for the rule (50+ settled bets) | 5,582 |
| Players flagged | 356 |
| True loss-chasers among the flagged | 294 |
| **Precision** | **83%** (294 of 356 alerts were real) |
| **Recall, all hidden chasers** | **39%** (294 of 750) |
| **Recall, chasers the rule could assess** | **52%** (294 of 569 with 50+ bets) |

How to read this: when the rule raises an alert it is usually right, but it misses many chasers. Most of the missed ones simply have fewer than 50 settled bets, so there is not enough history for a first-10 vs last-10 comparison. That is a real trade-off in responsible gambling: a high-precision rule avoids wrongly flagging customers but catches people late.

This is a rules-based baseline. A production system would combine more signals (deposit velocity, session length, time of day, self-exclusion history) and use a rolling window so that newer players can be assessed earlier.

---

## Tech stack

- **Google Colab** (Python, pandas, NumPy, Faker, PyArrow): data generation
- **Databricks Free Edition** (serverless): PySpark, Delta Lake, Unity Catalog, Auto Loader, Jobs, AI/BI Dashboards
- Cost: **free**

---

## How to run it

**1. Generate the data (Colab)**
```python
!pip install -q faker pyarrow
# upload data_generator/generate_betting_data.py to Colab, then run it
```
Download the resulting `betway_synth.zip`. Use the environment variables `N_PLAYERS`, `N_BETS`, `N_TX` and `DAYS` to change the size.

**2. Build the lakehouse (Databricks)**
1. Import `notebooks/betting_lakehouse_pipeline.py` as a notebook (Workspace → ⋮ → Import).
2. Connect to **Serverless** compute and run the first cell. It creates the `betting` schema and `raw` volume.
3. Upload `betway_synth.zip` to the volume (Catalog → workspace → betting → raw → Upload). Do not import the zip into the Workspace.
4. Run the remaining cells top to bottom.

**3. Automate and visualise**
- Jobs & Pipelines → Create job → add the notebook as a task → schedule it daily.
- Build an AI/BI dashboard on the Gold tables.

**Simulate a new day:** add a new `ingest_date=YYYY-MM-DD` folder under `landing/bets` and re-run. Only the new files are processed.

> Free Edition is serverless with compute limits. If a run is slow, reduce `N_BETS`.

---

## Repository structure

```
.
├── README.md
├── requirements.txt                    # for the data generator only
├── .gitignore
├── data_generator/
│   └── generate_betting_data.py        # Colab synthetic data generator
├── notebooks/
│   └── betting_lakehouse_pipeline.py   # Databricks notebook (Bronze/Silver/Gold)
└── docs/
    └── (add dashboard screenshots here)
```

---

## Dashboard

An AI/BI dashboard sits on top of the Gold tables, built from:

| View | Source table | What it shows |
|---|---|---|
| GGR over time, by country | `gold_daily_ggr` | Revenue trend and which markets drive it |
| Turnover by sport | `gold_daily_ggr` | Where betting volume is concentrated |
| Player tiers | `gold_player_value` | Split of VIP, Regular and Casual players |
| Retention cohorts | `gold_retention_cohorts` | How many players from each signup week are still betting |
| Responsible-gambling alerts | `gold_rg_alerts` | Players flagged for escalating stakes |

Every table can also be queried directly in the Databricks SQL editor, for example:

```sql
SELECT country, ROUND(SUM(ggr_zar), 0) AS ggr_zar,
       ROUND(100 * SUM(ggr_zar) / SUM(turnover_zar), 2) AS hold_pct
FROM workspace.betting.gold_daily_ggr
GROUP BY country
ORDER BY ggr_zar DESC;
```

---

## Possible extensions

- Rewrite Silver and Gold as **Lakeflow Declarative Pipelines** with built-in `expect` rules
- Add **liquid clustering** on `silver_bets (player_id, bet_date)`
- Add a **streaming** version for near-real-time bet events
- Add **fraud detection** on deposits and withdrawals
- Replace the rules-based responsible-gambling check with a trained model
- Add **unit tests** for the validation rules and CI on GitHub Actions

---

## What I learned

- **Quality gates need statistical thinking.** My first hold-percentage check failed on a healthy pipeline because small groups are naturally noisy. Looking at the failing rows showed the data was fine and the rule was wrong, so I moved the check to platform level, where it lands at 6.95% against a 7% target.
- **Precision and recall tell different stories.** The responsible-gambling rule is 83% precise but only finds 39% of loss-chasers, mostly because many have too little history. Having hidden ground truth made that visible, and it shows why a single "accuracy" number would have hidden the problem.
- **Idempotency matters more than speed.** Using Auto Loader checkpoints and MERGE means I can re-run the whole pipeline safely, which is what makes scheduling it as a Job reasonable.
- **At 100x the data**, I would replace the single-partition window used for player tiers (Spark warns about it) with approximate percentiles, add liquid clustering on `silver_bets`, and move Silver and Gold to Lakeflow Declarative Pipelines with `expect` rules instead of hand-written quarantine logic.
- **Next time**, I would add a rolling-window responsible-gambling rule so newer players can be assessed sooner, and unit tests for the validation rules.
