import requests, re, datetime as dt
def ls(u):
    try:
        t = requests.get(u, timeout=30).text; return re.findall(r'href="([^"?/][^"]*)"', t)
    except Exception as e: return [str(e)]
for day in ["20261128", "20261129"]:
    for cyc in ["00", "06", "12", "18"]:
        for name, u in [("aigfs", f"https://nomads.ncep.noaa.gov/pub/data/nccf/com/aigfs/prod/aigfs.{day}/{cyc}/model/atmos/grib2/"),
                        ("hgefs", f"https://nomads.ncep.noaa.gov/pub/data/nccf/com/hgefs/prod/hgefs.{day}/{cyc}/ensstat/products/atmos/grib2/")]:
            f = [x for x in ls(u) if x.endswith(".grib2")]
            sfc = sorted(x for x in f if ".sfc." in x)
            print(name, day, cyc, len(f), "sfc:", sfc[:1], sfc[-3:])
