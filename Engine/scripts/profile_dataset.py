#!/usr/bin/env python3
"""Read-only profile of the two official NASA log files.

Nothing is written; the .gz files are only read.  This is a *measurement*
script used to justify the parsing specification (it is NOT one of the four
ETL pipelines).  Usage:

    python scripts/profile_dataset.py NASA_access_log_Jul95.gz NASA_access_log_Aug95.gz

Lines are decoded as ISO-8859-1 so that every byte sequence is representable.
"""
import collections
import gzip
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from orchestrator.spec import LOG_RE, MONTHS, REQUEST_RE  # noqa: E402

RECORD = re.compile(LOG_RE, re.ASCII)
# First-pass pattern that requires METHOD PATH [PROTOCOL] (the rejected design).
STRICT = re.compile(
    r'^(\S+)\s+-\s+-\s+\[(\d{2})/(\w{3})/(\d{4}):(\d{2}):(\d{2}):(\d{2})\s+([^\]]+)\]'
    r'\s+"(\S+)\s+(\S+)(?:\s+(\S+))?"\s+(\d{3})\s+(\S+)$'
)
REQUEST = re.compile(REQUEST_RE, re.ASCII)


def main(paths):
    total = unmatched = strict_unmatched = bytes_dash = non_ascii = 0
    tokens = collections.Counter()
    paths_ct = collections.Counter()
    per_file = {}
    unmatched_samples = []
    for p in paths:
        n = 0
        with gzip.open(p, "rb") as fh:
            for raw in fh:
                n += 1
                total += 1
                line = raw.decode("latin-1").rstrip("\r\n")
                if any(ord(c) > 127 for c in line):
                    non_ascii += 1
                if not STRICT.match(line):
                    strict_unmatched += 1
                m = RECORD.match(line)
                if not m or m.group(3) not in MONTHS:
                    unmatched += 1
                    if len(unmatched_samples) < 5:
                        unmatched_samples.append(line[:160])
                    continue
                if m.group(11) == "-":
                    bytes_dash += 1
                req = REQUEST.match(m.group(9))
                tokens[min(len(m.group(9).split()), 4)] += 1
                if req.group(2):
                    paths_ct[req.group(2)] += 1
        per_file[p] = n
    print("lines per file      :", per_file)
    print("total lines         :", total)
    print("unmatched (final)   :", unmatched, unmatched_samples)
    print("unmatched (strict)  :", strict_unmatched)
    print("bytes == '-'        :", bytes_dash)
    print("lines with non-ASCII:", non_ascii)
    print("request tokens 1/2/3/4+:", [tokens[i] for i in (1, 2, 3, 4)])
    top = paths_ct.most_common(21)
    print("rank-20 vs rank-21 counts:", top[19][1], top[20][1])


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    main(sys.argv[1:])
