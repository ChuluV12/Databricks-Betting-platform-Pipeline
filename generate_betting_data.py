"""
Synthetic sportsbook + payments data generator (Colab friendly, 100% free).

Colab usage:
    !pip install -q faker pyarrow
    %run generate_betting_data.py        # or paste into a cell
    # then download betway_synth.zip from the Colab file browser

Everything is synthetic. Any resemblance to a real operator's data is coincidental;
FX rates are rough, fixed approximations.

The data is deliberately messy so the Databricks pipeline has real work to do:
  - duplicate bets / transactions
  - late-arriving events (1-3 days after the event)
  - null, negative and impossible values
  - inconsistent currency casing
  - slowly changing player attributes (KYC status changes)
  - ~1.5% "loss-chasing" players hidden in the data (ground truth saved separately)
"""
import os
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd
from faker import Faker

SEED = int(os.environ.get("SEED", 42))
N_PLAYERS = int(os.environ.get("N_PLAYERS", 50_000))
N_BETS = int(os.environ.get("N_BETS", 2_000_000))
N_TX = int(os.environ.get("N_TX", 400_000))
DAYS = int(os.environ.get("DAYS", 60))
OUT = Path(os.environ.get("OUT", "betway_synth"))

END = pd.Timestamp("2026-11-25")
START = END - pd.Timedelta(days=DAYS)
PARQUET_KW = dict(index=False, coerce_timestamps="us", allow_truncated_timestamps=True)

rng = np.random.default_rng(SEED)
Faker.seed(SEED)
fake = Faker()

COUNTRIES = {
    "ZA": dict(cur="ZAR", w=0.45, cc="+27"),
    "NG": dict(cur="NGN", w=0.30, cc="+234"),
    "KE": dict(cur="KES", w=0.15, cc="+254"),
    "GH": dict(cur="GHS", w=0.10, cc="+233"),
}
FX_TO_ZAR = {"ZAR": 1.0, "NGN": 0.0115, "KES": 0.139, "GHS": 1.20}  # synthetic
METHODS = {
    "ZA": ["card", "instant_eft", "ozow", "1voucher"],
    "NG": ["card", "bank_transfer", "opay", "paystack"],
    "KE": ["mpesa", "card", "airtel_money"],
    "GH": ["mtn_momo", "vodafone_cash", "card"],
}
SPORTS = ["football", "basketball", "tennis", "horse_racing", "cricket", "rugby"]
SPORT_P = [0.62, 0.10, 0.10, 0.08, 0.06, 0.04]
LEAGUES = {
    "football": ["EPL", "PSL", "UEFA CL", "La Liga", "NPFL", "KPL"],
    "basketball": ["NBA", "EuroLeague"],
    "tennis": ["ATP", "WTA"],
    "horse_racing": ["Kenilworth", "Greyville"],
    "cricket": ["SA20", "IPL", "Test"],
    "rugby": ["URC", "Currie Cup", "Rugby Championship"],
}
HOUR_W = np.array([2, 1, 1, 1, 1, 1, 2, 3, 3, 4, 4, 5, 5, 5, 5, 6, 7, 8, 9, 10, 10, 9, 6, 3], float)
HOUR_W /= HOUR_W.sum()


def make_ts(n):
    """Random event timestamps over the window with an evening peak (datetime64[ns])."""
    day = rng.integers(0, DAYS, n)
    hour = rng.choice(24, n, p=HOUR_W)
    sec = rng.integers(0, 3600, n)
    return (START + pd.to_timedelta(day * 86400 + hour * 3600 + sec, unit="s")).values


def make_ingest(ts, late_frac=0.03):
    """Ingest time = event time + small delay; a few rows arrive 1-3 days late."""
    delay = rng.integers(5, 600, len(ts)).astype("timedelta64[s]")
    late = rng.random(len(ts)) < late_frac
    delay = np.where(late, rng.integers(86400, 3 * 86400, len(ts)).astype("timedelta64[s]"), delay)
    return np.minimum(ts + delay, np.datetime64(END + pd.Timedelta(days=1)))


def write_partitioned(df, name):
    df = df.copy()
    df["_d"] = pd.to_datetime(df["ingest_ts"]).dt.strftime("%Y-%m-%d")
    for d, g in df.groupby("_d"):
        p = OUT / "landing" / name / f"ingest_date={d}"
        p.mkdir(parents=True, exist_ok=True)
        g.drop(columns="_d").to_parquet(p / "part-0000.parquet", **PARQUET_KW)


def write_single(df, folder, fname="part-0000.parquet"):
    p = OUT / folder
    p.mkdir(parents=True, exist_ok=True)
    df.to_parquet(p / fname, **PARQUET_KW)


# ---------------------------------------------------------------- players
codes = list(COUNTRIES)
country = rng.choice(codes, N_PLAYERS, p=[COUNTRIES[c]["w"] for c in codes])
currency = np.array([COUNTRIES[c]["cur"] for c in country])
ids = "P" + pd.Series(np.arange(1, N_PLAYERS + 1)).astype(str).str.zfill(7)
first = [fake.first_name() for _ in range(N_PLAYERS)]
last = [fake.last_name() for _ in range(N_PLAYERS)]
cc = np.array([COUNTRIES[c]["cc"] for c in country])
players = pd.DataFrame({
    "player_id": ids,
    "first_name": first,
    "last_name": last,
    "email": [f"{f}.{l}{i}@example.com".lower() for i, (f, l) in enumerate(zip(first, last))],
    "phone": [f"{c}{x}" for c, x in zip(cc, rng.integers(10**8, 10**9, N_PLAYERS))],
    "country": country,
    "currency": currency,
    "signup_ts": (END - pd.to_timedelta(rng.integers(0, 730 * 86400, N_PLAYERS), unit="s")).values,
    "birth_date": (END - pd.to_timedelta(rng.integers(18 * 365, 65 * 365, N_PLAYERS), unit="D")).values,
    "kyc_status": rng.choice(["pending", "verified", "rejected"], N_PLAYERS, p=[0.25, 0.70, 0.05]),
})
players["birth_date"] = pd.to_datetime(players["birth_date"]).dt.date

# slowly changing attributes -> SCD Type 2 in Silver
chg_idx = rng.choice(N_PLAYERS, int(N_PLAYERS * 0.12), replace=False)
signup_arr = players["signup_ts"].values
lo = np.maximum(signup_arr[chg_idx], np.datetime64(START)).astype("datetime64[s]").astype("int64")
hi = np.datetime64(END).astype("datetime64[s]").astype("int64")
chg_ts = (lo + (rng.random(len(chg_idx)) * (hi - lo)).astype("int64")).astype("datetime64[s]")
player_changes = pd.DataFrame({
    "player_id": ids.values[chg_idx],
    "kyc_status": rng.choice(["verified", "suspended", "self_excluded"], len(chg_idx), p=[0.80, 0.12, 0.08]),
    "change_ts": chg_ts.astype("datetime64[ns]"),
})

# player activity is heavy tailed; ~1.5% of the busiest players are loss-chasers
activity = rng.pareto(1.3, N_PLAYERS) + 1
p_act = activity / activity.sum()
top = np.argsort(-activity)[: int(N_PLAYERS * 0.15)]
chaser_idx = rng.choice(top, int(N_PLAYERS * 0.015), replace=False)
is_chaser = np.zeros(N_PLAYERS, bool)
is_chaser[chaser_idx] = True

# ------------------------------------------------------------------- bets
pidx = rng.choice(N_PLAYERS, N_BETS, p=p_act)
placed = make_ts(N_BETS)
placed = np.maximum(placed, signup_arr[pidx] + np.timedelta64(1, "h"))
placed = np.minimum(placed, np.datetime64(END))

sport = rng.choice(SPORTS, N_BETS, p=SPORT_P)
league = np.empty(N_BETS, dtype=object)
for s in SPORTS:
    m = sport == s
    league[m] = rng.choice(LEAGUES[s], m.sum())
market = rng.choice(["1X2", "over_under", "handicap", "both_teams_score", "outright"], N_BETS,
                    p=[0.45, 0.2, 0.15, 0.15, 0.05])
odds = np.clip(np.round(1.15 + rng.lognormal(0.7, 0.6, N_BETS), 2), 1.15, 100)

won = rng.random(N_BETS) < np.minimum(0.93 / odds, 0.95)   # ~7% bookmaker margin
status = np.where(won, "won", "lost")
status = np.where(rng.random(N_BETS) < 0.02, "void", status)

# stake in ZAR-equivalent, then converted into the player's currency
budget = rng.lognormal(0, 0.5, N_PLAYERS)
stake_zar = rng.lognormal(np.log(40), 0.9, N_BETS) * budget[pidx]

# loss-chasing: stakes escalate with each successive bet
o = np.lexsort((placed.astype("int64"), pidx))
sp = pidx[o]
starts = np.r_[0, np.flatnonzero(np.diff(sp)) + 1]
counts = np.diff(np.r_[starts, len(sp)])
rank = np.empty(N_BETS, int)
rank[o] = np.arange(N_BETS) - np.repeat(starts, counts)
stake_zar *= np.where(is_chaser[pidx], 1 + 0.03 * np.minimum(rank, 200), 1.0)

fx_player = np.array([FX_TO_ZAR[c] for c in currency])
stake = np.round(stake_zar / fx_player[pidx], 2)
payout = np.round(np.where(status == "won", stake * odds, np.where(status == "void", stake, 0.0)), 2)
settled = placed + (rng.integers(5, 180, N_BETS) * 60).astype("timedelta64[s]")

bets = pd.DataFrame({
    "bet_id": "B" + pd.Series(np.arange(1, N_BETS + 1)).astype(str).str.zfill(10),
    "player_id": ids.values[pidx],
    "sport": sport,
    "league": league,
    "market": market,
    "odds": odds,
    "stake": stake,
    "currency": currency[pidx],
    "status": status,
    "payout": payout,
    "placed_ts": placed,
    "settled_ts": settled,
})
bets["ingest_ts"] = make_ingest(settled)

# ---- inject dirt
r = rng.random(N_BETS)
bets.loc[r < 0.010, "stake"] = np.nan                         # missing stake
bets.loc[(r >= 0.010) & (r < 0.013), "stake"] *= -1           # negative stake
bets.loc[(r >= 0.013) & (r < 0.015), "odds"] = 0.5            # impossible odds
low = rng.random(N_BETS) < 0.01
bets.loc[low, "currency"] = bets.loc[low, "currency"].str.lower()   # 'zar' vs 'ZAR'
dups = bets.sample(frac=0.02, random_state=SEED).copy()
dups["ingest_ts"] = pd.to_datetime(dups["ingest_ts"]) + pd.to_timedelta(rng.integers(60, 6 * 3600, len(dups)), unit="s")
bets = pd.concat([bets, dups], ignore_index=True)

# ----------------------------------------------------------- transactions
tidx = rng.choice(N_PLAYERS, N_TX, p=p_act)
t_ts = np.maximum(make_ts(N_TX), signup_arr[tidx] + np.timedelta64(1, "h"))
t_ts = np.minimum(t_ts, np.datetime64(END))
tx_type = rng.choice(["deposit", "withdrawal"], N_TX, p=[0.72, 0.28])
amount_zar = np.where(tx_type == "deposit", rng.lognormal(np.log(150), 0.9, N_TX),
                      rng.lognormal(np.log(300), 1.0, N_TX))
tx_cur = currency[tidx]
amount = np.round(amount_zar / np.array([FX_TO_ZAR[c] for c in tx_cur]), 2)
method = np.empty(N_TX, dtype=object)
for c in codes:
    m = country[tidx] == c
    method[m] = rng.choice(METHODS[c], m.sum())
transactions = pd.DataFrame({
    "tx_id": "T" + pd.Series(np.arange(1, N_TX + 1)).astype(str).str.zfill(10),
    "player_id": ids.values[tidx],
    "tx_type": tx_type,
    "method": method,
    "amount": amount,
    "currency": tx_cur,
    "status": rng.choice(["success", "failed", "pending"], N_TX, p=[0.93, 0.05, 0.02]),
    "tx_ts": t_ts,
})
transactions["ingest_ts"] = make_ingest(t_ts)
r = rng.random(N_TX)
transactions.loc[r < 0.005, "amount"] = -transactions.loc[r < 0.005, "amount"]
tdups = transactions.sample(frac=0.01, random_state=SEED).copy()
tdups["ingest_ts"] = pd.to_datetime(tdups["ingest_ts"]) + pd.to_timedelta(rng.integers(60, 6 * 3600, len(tdups)), unit="s")
transactions = pd.concat([transactions, tdups], ignore_index=True)

# ------------------------------------------------------------------ write
if OUT.exists():
    import shutil
    shutil.rmtree(OUT)
write_partitioned(bets, "bets")
write_partitioned(transactions, "transactions")
write_single(players, "landing/players")
write_single(player_changes, "landing/player_changes")
write_single(pd.DataFrame({"currency": list(FX_TO_ZAR), "rate_to_zar": list(FX_TO_ZAR.values())}),
             "landing/fx_rates")
write_single(pd.DataFrame({"player_id": ids.values[chaser_idx], "is_chaser": True}),
             "ground_truth", "chasers.parquet")

zip_path = Path("betway_synth.zip")
with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as z:
    for f in OUT.rglob("*.parquet"):
        z.write(f, f.relative_to(OUT))

print(f"players={len(players):,}  bets={len(bets):,}  transactions={len(transactions):,}")
print(f"loss-chasers hidden in data: {len(chaser_idx):,}")
print(f"wrote {zip_path} ({zip_path.stat().st_size / 1e6:.1f} MB)")
