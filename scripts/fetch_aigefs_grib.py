"""
fetch_aigefs_grib.py

Purpose:
- Identify the latest available AIGEFS run (NOAA's 31-member GraphCast-based
  AI ensemble) on NOMADS.
- Why: Open-Meteo (scripts/fetch_aigefs.py) stopped ingesting AIGEFS after
  the 2026-12-16 12z run while NOAA kept publishing all four cycles; same fix
  as AIGFS/HGEFS in Nov 2026. fetch_aigefs.py stays as the first source.
- Download ONLY the 2m temperature ensemble mean field using NOMADS .idx byte-range extraction.
- Saves extracted GRIB2 slices locally with manifest.
"""

import datetime
import json
import os
import re
import requests
from pathlib import Path
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

def get_session():
    session = requests.Session()
    retries = Retry(total=5, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])
    session.mount('https://', HTTPAdapter(max_retries=retries))
    session.mount('http://', HTTPAdapter(max_retries=retries))
    return session

session = get_session()

# -----------------------------
# Configuration
# -----------------------------

BASE_URL = "https://nomads.ncep.noaa.gov/pub/data/nccf/com/aigefs/prod"
OUTPUT_DIR = "data/aigefs_grib"

FORECAST_HOURS = list(range(0, 385, 6))   # 0h to 384h (16 days), 6-hourly steps
CYCLES = ["18", "12", "06", "00"]               # order of preference
T2M_PATTERN = re.compile(r"TMP:2 m above ground")

# -----------------------------
# Helpers
# -----------------------------

def ensure_dir(path):
    os.makedirs(path, exist_ok=True)


# NOMADS refuses clients that exceed ~120 requests/minute. AIGFS, AIGEFS and
# RRFS (NOMADS-only) run side by side, so each paces itself to ~50/minute;
# unpaced, one fetcher's burst made the next one's checks fail ("no remote run").
_PACE_S = 1.2


def _pace():
    import time as _t
    _t.sleep(_PACE_S)


def url_exists(url, timeout=15):
    _pace()
    try:
        r = session.head(url, timeout=timeout)
        return r.status_code == 200
    except Exception:
        return False


def find_latest_available_runs(max_runs=3):
    now = datetime.datetime.now(datetime.UTC)
    runs = []

    for day_offset in [0, -1, -2, -3]:
        date = (now + datetime.timedelta(days=day_offset)).strftime("%Y%m%d")
        for cycle in CYCLES:
            # Check for the last forecast hour to ensure it's fully uploaded
            last_fh_str = f"{FORECAST_HOURS[-1]:03d}"
            test_file = f"aigefs.t{cycle}z.sfc.avg.f{last_fh_str}.grib2"
            test_url = f"{BASE_URL}/aigefs.{date}/{cycle}/ensstat/products/atmos/grib2/{test_file}"
            print(f"Checking AIGEFS availability: {date}_{cycle}Z (f{last_fh_str})")
            if url_exists(test_url):
                print(f"[OK] Found available full AIGEFS run: {date}_{cycle}Z")
                runs.append((date, cycle))
                if len(runs) >= max_runs:
                    return runs

    if not runs:
        # Check local cache fallback
        cached = sorted(
            [d for d in Path(OUTPUT_DIR).iterdir()
             if d.is_dir() and (d / "manifest.json").exists()],
            reverse=True
        ) if Path(OUTPUT_DIR).exists() else []
        if cached:
            print(f"[WARN] No remote AIGEFS run found. Falling back to cached: {cached[0].name}")
            return []
        raise RuntimeError("No fully available AIGEFS run found remotely or in local cache.")
    return runs


def fetch_idx(idx_url, timeout=15):
    _pace()
    r = session.get(idx_url, timeout=timeout)
    r.raise_for_status()
    return r.text


def parse_t2m_byte_range(idx_text):
    lines = idx_text.strip().splitlines()
    for i, line in enumerate(lines):
        if T2M_PATTERN.search(line):
            parts = line.split(":")
            start_byte = int(parts[1])
            if i + 1 < len(lines):
                next_parts = lines[i + 1].split(":")
                end_byte = int(next_parts[1]) - 1
            else:
                end_byte = None
            return start_byte, end_byte
    return None, None


def download_byte_range(url, start_byte, end_byte, output_path, timeout=30):
    _pace()
    headers = {}
    if end_byte is not None:
        headers["Range"] = f"bytes={start_byte}-{end_byte}"
    else:
        headers["Range"] = f"bytes={start_byte}-"

    r = session.get(url, headers=headers, stream=True, timeout=timeout)
    if r.status_code not in (200, 206):
        raise RuntimeError(f"Unexpected HTTP {r.status_code} for {url}")

    with open(output_path, "wb") as f:
        for chunk in r.iter_content(chunk_size=8192):
            f.write(chunk)

    size_kb = os.path.getsize(output_path) / 1024
    print(f"  [OK] Saved {size_kb:.1f} KB -> {os.path.basename(output_path)}")


def fetch_latest_aigefs():
    print("\n--- AIGEFS GRIB SYNC SERVICE ---")
    ensure_dir(OUTPUT_DIR)
    try:
        from run_store import plan as _plan_runs
        available_runs = _plan_runs(find_latest_available_runs(max_runs=8), "AIGEFS", keep_latest=2)   # newest 2 for TDD + change maps
    except Exception as e:
        print(f"Error finding runs: {e}")
        return

    for run_date, cycle in available_runs:
        run_id = f"{run_date}_{cycle}"
        run_dir = os.path.join(OUTPUT_DIR, run_id)
        mani_path = os.path.join(run_dir, "manifest.json")

        # Check if we already have it fully downloaded (both manifest and GRIB files exist)
        grib_files = [f for f in os.listdir(run_dir) if f.endswith(".grib2")] if os.path.exists(run_dir) else []
        if os.path.exists(mani_path) and len(grib_files) >= len(FORECAST_HOURS):
            try:
                with open(mani_path, "r") as f:
                    mani = json.load(f)
                if FORECAST_HOURS[-1] in mani.get("forecast_hours", []):
                    print(f"[{run_id}Z] Already fetched fully (manifest and GRIBs present). Skipping.")
                    continue
            except:
                pass

        ensure_dir(run_dir)
        print(f"\nFetching AIGEFS run: {run_id}Z (t2m only via byte-range)")

        fetched_hours = []
        skipped_hours = []

        for fh in FORECAST_HOURS:
            fh_str = f"{fh:03d}"
            base_name = f"aigefs.t{cycle}z.sfc.avg.f{fh_str}.grib2"
            base_url = f"{BASE_URL}/aigefs.{run_date}/{cycle}/ensstat/products/atmos/grib2/{base_name}"
            idx_url = base_url + ".idx"
            output_path = os.path.join(run_dir, base_name)

            # Step 1: fetch index
            try:
                idx_text = fetch_idx(idx_url)
            except Exception as e:
                print(f"  [ERR] Could not fetch .idx for f{fh_str}: {e}")
                skipped_hours.append(fh)
                continue

            # Step 2: locate 2m temp
            start_byte, end_byte = parse_t2m_byte_range(idx_text)
            if start_byte is None:
                print(f"  [ERR] TMP:2 m above ground not found in .idx for f{fh_str}")
                skipped_hours.append(fh)
                continue

            # Step 3: download
            try:
                download_byte_range(base_url, start_byte, end_byte, output_path)
                fetched_hours.append(fh)
            except Exception as e:
                print(f"  [ERR] Download failed: {e}")
                skipped_hours.append(fh)

        manifest = {
            "model": "AIGEFS",
            "run_date": run_date,
            "cycle": cycle,
            "field": "TMP:2 m above ground (byte-range extracted)",
            "forecast_hours": fetched_hours,
            "skipped_hours": skipped_hours,
            "created_utc": datetime.datetime.now(datetime.UTC).isoformat()
        }

        with open(os.path.join(run_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f, indent=2)

        print(f"\nFetch complete for AIGEFS {run_id}.")


if __name__ == "__main__":
    fetch_latest_aigefs()
