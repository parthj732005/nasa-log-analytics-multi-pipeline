#!/usr/bin/env python3
"""Download the two official NASA HTTP log archives (July and August 1995) into the data folder.

    python scripts/download_data.py                 # into NASA_DATA_DIR, else the Engine folder
    python scripts/download_data.py --data-dir D    # into folder D
    python scripts/download_data.py --verify-only   # just check the files that are already there

Source: the Internet Traffic Archive, https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html
The files are public; they are not stored in this repository. Downloading is not part of any measured runtime.
Existing files are kept. After downloading, the line counts are checked (3,461,613 lines in total).
"""
import argparse
import gzip
import sys
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from orchestrator.config import OFFICIAL_FILES, data_directory  # noqa: E402

BASE_URL = "https://ita.ee.lbl.gov/traces/"
EXPECTED_LINES = {"NASA_access_log_Jul95.gz": 1_891_715, "NASA_access_log_Aug95.gz": 1_569_898}


def download(url, target):
    tmp = target.with_suffix(target.suffix + ".part")
    request = urllib.request.Request(url, headers={"User-Agent": "nasa-log-analytics-downloader"})
    with urllib.request.urlopen(request, timeout=60) as response, open(tmp, "wb") as out:
        total = int(response.headers.get("Content-Length") or 0)
        done = 0
        while True:
            chunk = response.read(1 << 20)
            if not chunk:
                break
            out.write(chunk)
            done += len(chunk)
            if total:
                print("\r  %s  %5.1f %%" % (target.name, 100.0 * done / total), end="", flush=True)
    tmp.replace(target)
    print()


def count_lines(path):
    with gzip.open(path, "rb") as fh:
        return sum(1 for _ in fh)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data-dir", help="target folder (default: NASA_DATA_DIR or the Engine folder)")
    ap.add_argument("--verify-only", action="store_true", help="do not download, only check the files")
    ap.add_argument("--base-url", default=BASE_URL, help="download location (default: %(default)s)")
    args = ap.parse_args()

    folder = data_directory(args.data_dir)
    folder.mkdir(parents=True, exist_ok=True)
    ok = True
    for name in OFFICIAL_FILES:
        target = folder / name
        if not target.exists():
            if args.verify_only:
                print("missing: %s" % target)
                ok = False
                continue
            print("downloading %s ..." % name)
            try:
                download(args.base_url.rstrip("/") + "/" + name, target)
            except Exception as exc:
                print("download failed for %s: %s" % (name, exc))
                print("Download it manually from https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html into %s" % folder)
                ok = False
                continue
        lines = count_lines(target)
        status = "OK" if lines == EXPECTED_LINES[name] else "UNEXPECTED (expected %d)" % EXPECTED_LINES[name]
        print("%s: %d lines - %s" % (name, lines, status))
        ok = ok and lines == EXPECTED_LINES[name]
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
