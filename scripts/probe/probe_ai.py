import requests
B = "https://nomads.ncep.noaa.gov/pub/data/nccf/com"
for d, c in [("20261128","00"),("20261128","06"),("20261128","12"),("20261128","18"),("20261129","00")]:
    for fh in (348, 354, 360, 384):
        u = f"{B}/aigfs/prod/aigfs.{d}/{c}/model/atmos/grib2/aigfs.t{c}z.sfc.f{fh:03d}.grib2"
        try: s = requests.head(u, timeout=20).status_code
        except Exception as e: s = str(e)[:40]
        print("aigfs", d, c, fh, s)
    for fh in (234, 240):
        u = f"{B}/hgefs/prod/hgefs.{d}/{c}/ensstat/products/atmos/grib2/hgefs.t{c}z.sfc.avg.f{fh:03d}.grib2"
        try: s = requests.head(u, timeout=20).status_code
        except Exception as e: s = str(e)[:40]
        print("hgefs", d, c, fh, s)
r = requests.get(f"{B}/aigfs/prod/aigfs.20261128/12/model/atmos/grib2/", timeout=30)
import re; print(re.findall(r'href="([^"]+)"', r.text)[:5], len(r.text))
