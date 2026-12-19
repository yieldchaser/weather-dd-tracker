"""
Europe wind drought & Dunkelflaute stress (TTF gas-for-power).

Inputs
  * ECMWF IFS ENS (51 members) hourly 100 m wind at NW Europe / North Sea wind
    nodes, from Open-Meteo. Each member's hourly wind goes through the same
    fleet power curve as the US wind model (scripts/wind/forecast_wind_power.py),
    then capacity-weighted across nodes; daily CF = mean of hourly fleet CF,
    ensemble CF = mean over members (CF of the mean wind would understate
    output, the curve is not linear).
  * Wind normal: ERA5 100 m wind through the same curve, 2015-2024 daily mean
    CF by calendar day, 31-day circular smoothing. Cached in
    data/europe/wind_climo.json, rebuilt when missing or older than a year.
  * Heating demand: the latest ECMWF ENS run in outputs/europe/europe_weather.json
    (gas-weighted HDD °F, 30-yr normal and its daily standard deviation).

Stress index (0-100), per day
  wind_deficit = clip((cf_normal - cf) / cf_normal, 0, 1)   share of normal wind missing
  cold         = clip(0.5 + hdd_anomaly / (2 * sd_30y), 0, 1) 0.5 = normal, 1 = +1 sd colder
  stress       = 100 * (0.6 * wind_deficit + 0.4 * cold)
  Dunkelflaute flag: fleet CF < 25 % and HDD at or above normal.

Writes outputs/europe/wind_stress.json. Never overwrites a good file with an
empty one; a failure leaves the previous file in place.
"""
import datetime as dt
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts" / "wind"))
from forecast_wind_power import wind_power_curve, CURVE_VERSION  # noqa: E402

DATA_DIR = ROOT / "data" / "europe"
OUT_DIR = ROOT / "outputs" / "europe"
CLIMO_PATH = DATA_DIR / "wind_climo.json"
EUROPE_JSON = OUT_DIR / "europe_weather.json"
OUT_PATH = OUT_DIR / "wind_stress.json"

ENSEMBLE_URL = "https://ensemble-api.open-meteo.com/v1/ensemble"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
META_URL = "https://ensemble-api.open-meteo.com/data/ecmwf_ifs025_ensemble/static/meta.json"

CLIMO_YEARS = (2015, 2024)
FORECAST_DAYS = 15
MIN_HOURS = 18            # hours with data needed for a daily value
DROUGHT_CF = 0.25
STRONG_CF = 0.42
W_WIND, W_COLD = 0.6, 0.4

# (name, lat, lon, approx installed GW). Capacities are rounded 2025 figures,
# used only as relative weights within the NW Europe fleet.
NODES = [
    ("UK East Coast offshore", 54.0, 1.8, 9.0),
    ("Scotland", 57.6, -3.6, 10.0),
    ("UK Irish Sea", 53.8, -3.6, 3.5),
    ("German Bight offshore", 54.3, 6.5, 7.5),
    ("Northern Germany onshore", 53.3, 8.8, 30.0),
    ("Eastern Germany onshore", 52.5, 12.5, 20.0),
    ("German Baltic offshore", 54.6, 13.6, 1.5),
    ("Netherlands", 52.6, 4.6, 11.0),
    ("Belgium offshore", 51.6, 2.9, 2.3),
    ("Denmark", 56.0, 8.6, 7.5),
    ("Northern France", 50.0, 2.8, 10.0),
]
TOTAL_GW = sum(n[3] for n in NODES)


def get_json(url, params, timeout=120, attempts=5):
    last = None
    for i in range(attempts):
        try:
            r = requests.get(url, params=params, timeout=timeout)
        except requests.RequestException as e:
            last = e
        else:
            if r.status_code == 400:  # bad request: retrying will not help
                raise RuntimeError(f"400 from {url}: {r.text[:200]}")
            if r.status_code == 429 or r.status_code >= 500:
                last = RuntimeError(f"{r.status_code} from {url}")
            else:
                r.raise_for_status()
                return r.json()
        time.sleep(15 * (i + 1))
    raise RuntimeError(f"GET {url} failed: {last}")


def curve(arr):
    return np.vectorize(wind_power_curve, otypes=[float])(arr)


def fleet_daily_cf(times, node_cf):
    """node_cf: list (per node) of hourly CF arrays (NaN = missing).
    Capacity-weighted over nodes reporting that hour; an hour needs nodes
    covering >= 80 % of capacity. Returns pd.Series of daily mean CF."""
    caps = np.array([n[3] for n in NODES])[:, None]
    m = np.vstack(node_cf)
    ok = ~np.isnan(m)
    cap_ok = (caps * ok).sum(axis=0)
    num = np.nansum(np.where(ok, m * caps, 0.0), axis=0)
    hourly = np.where(cap_ok >= 0.8 * TOTAL_GW, num / np.where(cap_ok > 0, cap_ok, 1), np.nan)
    s = pd.Series(hourly, index=pd.to_datetime(times))
    g = s.groupby(s.index.date)
    daily = g.mean().where(g.count() >= MIN_HOURS)
    return daily.dropna()


# ─────────────────────────── climatology ───────────────────────────
def build_climo():
    y0, y1 = CLIMO_YEARS
    node_cf, times = [], None
    for name, lat, lon, _gw in NODES:
        js = get_json(ARCHIVE_URL, {
            "latitude": lat, "longitude": lon, "start_date": f"{y0}-01-01", "end_date": f"{y1}-12-31",
            "hourly": "wind_speed_100m", "models": "era5", "wind_speed_unit": "ms", "timezone": "UTC",
        }, timeout=300)
        h = js["hourly"]
        if times is None:
            times = h["time"]
        elif h["time"] != times:
            raise RuntimeError(f"ERA5 time axis mismatch at {name}")
        ws = np.array([np.nan if v is None else v for v in h["wind_speed_100m"]], dtype=float)
        node_cf.append(np.where(np.isnan(ws), np.nan, curve(np.nan_to_num(ws))))
        print(f"[WindStress] ERA5 {name}: mean CF {np.nanmean(node_cf[-1]):.3f}")
        time.sleep(2)
    daily = fleet_daily_cf(times, node_cf)
    daily.index = pd.to_datetime(daily.index)
    g = daily.groupby([daily.index.month, daily.index.day]).mean()
    ref = pd.date_range("2001-01-01", "2001-12-31")
    vals = np.array([g.get((d.month, d.day), np.nan) for d in ref])
    vals = pd.Series(vals).interpolate(limit_direction="both").to_numpy()
    w = 31
    ext = np.concatenate([vals[-w:], vals, vals[:w]])
    sm = np.convolve(ext, np.ones(w) / w, mode="same")[w:-w]
    climo = {f"{d.month:02d}-{d.day:02d}": round(float(v), 4) for d, v in zip(ref, sm)}
    climo["02-29"] = climo["02-28"]
    out = {"built_utc": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%MZ"), "years": list(CLIMO_YEARS),
           "curve_version": CURVE_VERSION, "nodes": [n[0] for n in NODES], "cf": climo}
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    CLIMO_PATH.write_text(json.dumps(out, separators=(",", ":")))
    print(f"[WindStress] Climatology built: Jan 15 CF {climo['01-15']:.3f}, Jul 15 CF {climo['07-15']:.3f}")
    return out


def load_climo():
    if CLIMO_PATH.exists():
        c = json.loads(CLIMO_PATH.read_text())
        age = dt.datetime.now(dt.UTC) - dt.datetime.strptime(c["built_utc"], "%Y-%m-%dT%H:%MZ").replace(tzinfo=dt.UTC)
        if (c.get("curve_version") == CURVE_VERSION and c.get("nodes") == [n[0] for n in NODES]
                and age.days < 365):
            return c
    try:
        return build_climo()
    except Exception as e:  # noqa: BLE001
        print(f"[WindStress][WARN] climatology build failed: {e}")
        if CLIMO_PATH.exists():
            return json.loads(CLIMO_PATH.read_text())  # stale beats none
        return None


# ─────────────────────────── forecast ───────────────────────────
def served_run():
    try:
        js = get_json(META_URL, {}, timeout=30, attempts=3)
        t = js.get("last_run_initialisation_time")
        return dt.datetime.fromtimestamp(int(t), dt.UTC).strftime("%Y%m%d_%H") if t else None
    except Exception as e:  # noqa: BLE001
        print(f"[WindStress][WARN] run metadata: {e}")
        return None


def fetch_forecast():
    js = get_json(ENSEMBLE_URL, {
        "latitude": ",".join(str(n[1]) for n in NODES), "longitude": ",".join(str(n[2]) for n in NODES),
        "hourly": "wind_speed_100m", "models": "ecmwf_ifs025_ensemble", "forecast_days": FORECAST_DAYS,
        "timezone": "UTC", "wind_speed_unit": "ms",
    })
    res = js if isinstance(js, list) else [js]
    if len(res) != len(NODES):
        raise RuntimeError(f"expected {len(NODES)} locations, got {len(res)}")
    times = res[0]["hourly"]["time"]
    members = sorted(k for k in res[0]["hourly"] if k.startswith("wind_speed_100m"))
    member_daily = []
    for mk in members:
        node_cf = []
        for r in res:
            if r["hourly"]["time"] != times:
                raise RuntimeError("forecast time axis mismatch between nodes")
            ws = np.array([np.nan if v is None else v for v in r["hourly"].get(mk, [None] * len(times))], dtype=float)
            node_cf.append(np.where(np.isnan(ws), np.nan, curve(np.nan_to_num(ws))))
        member_daily.append(fleet_daily_cf(times, node_cf))
    df = pd.DataFrame(member_daily)  # rows = members, cols = dates
    df = df.loc[:, df.notna().sum(axis=0) >= 0.8 * len(members)]
    return df, len(members)


def main():
    climo = load_climo()
    if climo is None:
        print("[WindStress] No wind climatology; nothing written.")
        return 1
    try:
        df, n_mem = fetch_forecast()
    except Exception as e:  # noqa: BLE001
        print(f"[WindStress][WARN] forecast fetch failed: {e}; keeping previous output.")
        return 1
    if df.shape[1] < 5:
        print(f"[WindStress] Only {df.shape[1]} forecast days; keeping previous output.")
        return 1

    hdd, normals, hdd_run = {}, {}, None
    if EUROPE_JSON.exists():
        ej = json.loads(EUROPE_JSON.read_text())
        normals = ej.get("normals", {})
        runs = (ej.get("models", {}).get("ECMWF_ENS") or {}).get("runs") or []
        if runs:
            r0 = runs[0]
            hdd_run = r0["run_id"]
            hdd = {d: v for d, v in zip(r0["dates"], r0["hdd_mean"]) if v is not None}

    today = dt.datetime.now(dt.UTC).date()
    days = []
    for d in sorted(df.columns):
        if d < today:
            continue
        ds = d.strftime("%Y-%m-%d")
        col = df[d].dropna()
        cf = float(col.mean())
        cf_n = climo["cf"].get(d.strftime("%m-%d"))
        wind_def = None if not cf_n else float(np.clip((cf_n - cf) / cf_n, 0, 1))
        h = hdd.get(ds)
        nrm = normals.get(d.strftime("%m-%d"))
        h_n = nrm[0] if nrm else None
        sd = nrm[2] if nrm and len(nrm) > 2 and nrm[2] else None
        cold = None
        if h is not None and h_n is not None and sd:
            cold = float(np.clip(0.5 + (h - h_n) / (2 * sd), 0, 1))
        stress = None
        if wind_def is not None and cold is not None:
            stress = round(100 * (W_WIND * wind_def + W_COLD * cold))
        days.append({
            "date": ds,
            "cf": round(cf, 4), "cf_p10": round(float(col.quantile(0.1)), 4), "cf_p90": round(float(col.quantile(0.9)), 4),
            "cf_normal": cf_n, "p_drought": round(float((col < DROUGHT_CF).mean()), 3),
            "hdd": h, "hdd_normal": h_n, "hdd_sd": sd,
            "wind_deficit": None if wind_def is None else round(wind_def, 3),
            "cold": None if cold is None else round(cold, 3),
            "stress": stress,
            "dunkelflaute": bool(cf < DROUGHT_CF and h is not None and h_n is not None and h >= h_n),
        })
    if not days:
        print("[WindStress] No forecast days from today on; keeping previous output.")
        return 1
    payload = {
        "generated_utc": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%MZ"),
        "wind_model": "ECMWF IFS ENS (Open-Meteo, 100 m)", "wind_run": served_run(), "members": n_mem,
        "hdd_model": "ECMWF ENS", "hdd_run": hdd_run,
        "climo_years": climo["years"], "curve_version": CURVE_VERSION,
        "thresholds": {"drought_cf": DROUGHT_CF, "strong_cf": STRONG_CF},
        "weights": {"wind": W_WIND, "cold": W_COLD},
        "nodes": [{"name": n[0], "lat": n[1], "lon": n[2], "gw": n[3]} for n in NODES],
        "days": days,
    }
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    tmp = OUT_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, separators=(",", ":")))
    tmp.replace(OUT_PATH)
    pk = max((d for d in days if d["stress"] is not None), key=lambda d: d["stress"], default=None)
    print(f"[WindStress] Wrote {OUT_PATH}: {len(days)} days, mean CF {np.mean([d['cf'] for d in days]):.3f}"
          + (f", peak stress {pk['stress']} on {pk['date']}" if pk else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
