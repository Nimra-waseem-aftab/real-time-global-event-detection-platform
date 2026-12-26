"""Historical data downloader: python app/download.py [days]

Downloads GDELT 15-minute event files in parallel into data/, skipping files
already on disk so reruns are cheap. Upload the result to HDFS afterwards
(see README, historical module).
"""
import os
import sys
from concurrent.futures import ThreadPoolExecutor

from common import read_zip, recent_files

DAYS = int((sys.argv[1:] or [2])[0])
os.makedirs("data", exist_ok=True)


def one(url):
    path = "data/" + url.rsplit("/", 1)[-1][:-4]        # strip .zip
    if os.path.exists(path) and os.path.getsize(path) > 0:
        return "exists"
    try:
        with open(path, "w", encoding="utf-8") as out:
            out.write(read_zip(url))
        return "downloaded"
    except Exception as e:
        print("skipped", url, e)
        return "skipped"


urls = recent_files(96 * DAYS)
with ThreadPoolExecutor(max_workers=8) as pool:
    results = list(pool.map(one, urls))
print(f"done: {results.count('downloaded')} downloaded, "
      f"{results.count('exists')} already present, "
      f"{results.count('skipped')} skipped, of {len(urls)} files")
