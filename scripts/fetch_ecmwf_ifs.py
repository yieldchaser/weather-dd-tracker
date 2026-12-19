"""
fetch_ecmwf_ifs.py

Fetches ECMWF IFS HRES 2m temperature for the Continental US (CONUS) only.

COMPATIBILITY: Updated for ECMWF IFS Cycle 50r1 (May 12, 2026 upgrade).
  Uses stream="oper", type="fc" (new 50r1 mapping, formerly HRES).
  Requires: ecmwf-opendata >=0.3.3 (latest PyPI: 0.3.29).

Geographic scope:
  - Lat: 25°N – 50°N  (lower 48 states)
  - Lon: 235°E – 295°E (= -125°W to -65°W, Pacific to Atlantic coast)

This is intentionally scoped to CONUS because:
  - This pipeline targets Henry Hub natural gas prices.
  - HH is driven by US domestic heating/cooling demand.
  - Global or non-CONUS data adds noise, not signal, at this stage.
  - LNG export / European demand integration is Phase 2.

Strategy:
  - Try multiple ECMWF cycles (newest -> oldest) until one is fully available.
  - Validate the downloaded GRIB has all 16 expected forecast timesteps.
  - Request resol=0p25 with CONUS area bounding box to minimise download size.
"""

import os
import datetime
from ecmwf.opendata import Client  # noqa: F401 (import check: fail fast if missing)
import ecmwf_od

BASE_DIR = "data/ecmwf"
CYCLES   = ["18", "12", "06", "00"]          # newest -> oldest
EXPECTED_STEPS = list(range(0, 361, 6)) # 0, 6, 12, 18, 24 … 360 h (15 days)

# CONUS bounding box [N, W, S, E] in degrees
# ECMWF OpenData uses [north, west, south, east] convention for `area`
ECMWF_AREA = [50, -125, 25, -65]   # North, West, South, East


def today():
    return datetime.datetime.now(datetime.UTC).strftime("%Y%m%d")


def count_grib_messages(path):
    """Count GRIB messages in a file using eccodes."""
    try:
        import eccodes
        count = 0
        with open(path, "rb") as f:
            while True:
                msg = eccodes.codes_grib_new_from_file(f)
                if msg is None:
                    break
                eccodes.codes_release(msg)
                count += 1
        return count
    except Exception as e:
        print(f"  Could not validate GRIB step count: {e}")
        return None


def fetch(max_runs=6):
    from run_store import stored_runs
    have = stored_runs("ECMWF")
    runs_fetched = 0
    newest_seen = 0
    now = datetime.datetime.now(datetime.UTC)

    # Newest two runs always (their GRIBs feed the maps); older runs only when
    # missing from tdd_master (outage recovery while ECMWF still serves them).
    for day_offset in [0, -1, -2, -3]:
        date = (now + datetime.timedelta(days=day_offset)).strftime("%Y%m%d")

        for cycle in CYCLES:
            if runs_fetched >= max_runs:
                return
                
            run_id  = f"{date}_{cycle}"
            if newest_seen >= 2 and run_id in have:
                continue
            out_dir = os.path.join(BASE_DIR, run_id)
            os.makedirs(out_dir, exist_ok=True)
            target  = os.path.join(out_dir, "ifs_t2m.grib2")

            # Check if we already have it fully downloaded
            if os.path.exists(target):
                msg_count = count_grib_messages(target)
                if msg_count is not None and msg_count >= len(EXPECTED_STEPS):
                    print(f"[{run_id}Z] Already fetched fully. Skipping.")
                    runs_fetched += 1
                    newest_seen += 1
                    continue

            print(f"Trying ECMWF IFS HRES: {run_id} (CONUS area only)")
            try:
                ecmwf_od.retrieve(
                    model="ifs",
                    stream="oper",
                    type="fc",
                    resol="0p25",
                    date=date,
                    time=cycle,
                    step=[str(x) for x in EXPECTED_STEPS],
                    param="2t",
                    area=ECMWF_AREA,
                    target=target,
                )

                msg_count = count_grib_messages(target)
                if msg_count is not None and msg_count < len(EXPECTED_STEPS):
                    print(f"  [WARN] Incomplete: expected {len(EXPECTED_STEPS)} steps, "
                          f"got {msg_count}. Deleting.")
                    os.remove(target)
                    continue

                steps_confirmed = msg_count if msg_count else "unknown"
                print(f"[OK] Success: {run_id} ({steps_confirmed} GRIB messages, CONUS only)")
                runs_fetched += 1
                newest_seen += 1

            except Exception as e:
                print(f"[ERR] {run_id} not available: {e}")

    if runs_fetched == 0:
        print("No complete ECMWF IFS runs available today. Exiting gracefully without crash for downstream AI runs.")


if __name__ == "__main__":
    fetch()
