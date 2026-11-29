import requests, re
def ls(u):
    try:
        r = requests.get(u, timeout=30); return r.status_code, re.findall(r'href="([^"?/][^"]*)"', r.text), r.text[:120]
    except Exception as e: return 0, [], str(e)
for u in ["https://nomads.ncep.noaa.gov/pub/data/nccf/com/aigfs/prod/",
          "https://nomads.ncep.noaa.gov/pub/data/nccf/com/aigfs/prod/aigfs.20261128/",
          "https://nomads.ncep.noaa.gov/pub/data/nccf/com/aigfs/prod/aigfs.20261128/12/",
          "https://nomads.ncep.noaa.gov/pub/data/nccf/com/aigfs/prod/aigfs.20261128/12/model/",
          "https://nomads.ncep.noaa.gov/pub/data/nccf/com/aigfs/prod/aigfs.20261128/12/model/atmos/",
          "https://nomads.ncep.noaa.gov/pub/data/nccf/com/aigfs/prod/aigfs.20261128/12/model/atmos/grib2/",
          "https://nomads.ncep.noaa.gov/pub/data/nccf/com/hgefs/prod/hgefs.20261128/12/",
          "https://nomads.ncep.noaa.gov/pub/data/nccf/com/hgefs/prod/hgefs.20261128/12/ensstat/products/atmos/grib2/",
          "https://noaa-nws-graphcastgfs-pds.s3.amazonaws.com/?list-type=2&delimiter=/&max-keys=20",
          "https://noaa-oar-mlwp-data.s3.amazonaws.com/?list-type=2&delimiter=/&max-keys=20"]:
    c, items, head = ls(u)
    files = [x for x in items if x.endswith('grib2')]
    print(c, u.split('com/')[-1][:90], len(items), items[:8], 'sfc tail:', sorted(x for x in files if '.sfc.' in x)[-3:], '' if items else head)
