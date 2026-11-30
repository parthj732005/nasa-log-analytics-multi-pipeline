#!/usr/bin/env python3
"""Generates tests/fixtures/edge_cases.log (development fixture; never used for
reported results). Deterministic: re-running produces the identical file.

Covers: '-' and non-numeric bytes, 0/1/2/>=4 request tokens, quotes inside the
request, non-dash ident/user, case-variant hosts, extra spaces, every status
class around the 400-599 boundary, leading-zero statuses, a latin-1 byte, day
boundaries, a tie at the Q2 top-20 cut-off, and many malformed variants.
"""
from pathlib import Path

OUT = Path(__file__).resolve().parent / "fixtures" / "edge_cases.log"
lines = []


def add(s):
    lines.append(s.encode("latin-1") if isinstance(s, str) else s)


# --- normal and byte-field cases
add('199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET /history/apollo/ HTTP/1.0" 200 6245')
add('unicomp6.unicomp.net - - [01/Jul/1995:00:00:06 -0400] "GET /shuttle/countdown/ HTTP/1.0" 200 3985')
add('burger.letters.com - - [01/Jul/1995:00:00:11 -0400] "GET /shuttle/countdown/liftoff.html HTTP/1.0" 304 0')
add('burger.letters.com - - [01/Jul/1995:00:00:12 -0400] "GET /images/NASA-logosmall.gif HTTP/1.0" 304 -')
add('host.nonnum.net - - [01/Jul/1995:00:01:00 -0400] "GET /bytes/weird.html HTTP/1.0" 200 abc')
# --- request token variants
add('asgard.cs.colorado.edu - - [01/Jul/1995:11:31:47 -0400] "GET /icons/back.xbm " 200 506')
add('nopr.example.com - - [01/Jul/1995:11:32:00 -0400] "GET /no-protocol.html" 200 100')
add('onetok.example.com - - [02/Jul/1995:08:00:00 -0400] "GET" 400 -')
add('firewall.dfw.ibm.com - - [02/Jul/1995:07:34:34 -0400] "1/history/apollo/images/" 400 -')
add('empty.example.com - - [02/Jul/1995:08:00:05 -0400] "" 400 -')
add('gpotterpc.llnl.gov - - [01/Jul/1995:22:26:51 -0400] "GET /htbin/wais.pl?orbit sts71 HTTP/1.0" 200 317')
add('quote.example.com - - [03/Jul/1995:10:00:00 -0400] "GET /x"y HTTP/1.0" 404 -')
add('ident.example.com userx bob [03/Jul/1995:10:00:01 -0400] "GET /ident.html HTTP/1.0" 200 55')
add('Host.Case.Com - - [03/Jul/1995:11:00:00 -0400] "GET /case.html HTTP/1.0" 200 10')
add('host.case.com - - [03/Jul/1995:11:00:01 -0400] "GET /case.html HTTP/1.0" 404 -')
add('spaces.example.com  -  -  [03/Jul/1995:12:00:00 -0400]  "GET /sp.html HTTP/1.0"  200  77 ')
# --- status boundaries and leading zeros
for st in (399, 400, 404, 500, 503, 599, 600):
    add('status%d.example.com - - [04/Jul/1995:00:00:00 -0400] "GET /st/%d.html HTTP/1.0" %d 1' % (st, st, st))
add('lead0.example.com - - [04/Jul/1995:00:00:01 -0400] "GET /lead0.html HTTP/1.0" 099 1')
add('lead00.example.com - - [04/Jul/1995:00:00:02 -0400] "GET /lead00.html HTTP/1.0" 007 1')
# --- non-ASCII (latin-1 byte) and day boundaries
add(b'port9.trytel.com - - [31/Aug/1995:13:19:14 -0400] "GET /facts\xe9faq12.html HTTP/1.0" 404 -')
add('edge.example.com - - [31/Jul/1995:23:59:59 -0400] "GET /edge.html HTTP/1.0" 200 5')
add('edge.example.com - - [01/Aug/1995:00:00:00 -0400] "GET /edge.html HTTP/1.0" 200 5')
# --- all-error hour (distinct error hosts)
for i in range(3):
    add('err%d.example.com - - [05/Jul/1995:15:%02d:00 -0400] "GET /boom.html HTTP/1.0" 500 -' % (i % 2, i))
# --- one popular path with repeated hosts and a mix of statuses
for i in range(10):
    st = 404 if i in (2, 3, 4) else 200
    add('pop%d.example.com - - [06/Jul/1995:09:%02d:00 -0400] "GET /popular.html HTTP/1.0" %d %d'
        % (i % 4, i, st, 100 + i))
# --- tie at the top-20 cut-off: 5 paths x3 requests, 20 paths x2 requests (>20 paths)
for i in range(1, 26):
    reps = 3 if i <= 5 else 2
    for j in range(reps):
        add('t%d.example.com - - [07/Jul/1995:10:%02d:%02d -0400] "GET /p%02d HTTP/1.0" 200 %d'
            % (j % 3, i, j, i, 10 * i + j))
# --- malformed variants (must be counted, not dropped)
add('alyssa.p')
add('badmonth.example.com - - [01/Foo/1995:00:00:01 -0400] "GET /bm.html HTTP/1.0" 200 1')
add('lowermonth.example.com - - [01/jul/1995:00:00:01 -0400] "GET /lm.html HTTP/1.0" 200 1')
add('hour24.example.com - - [01/Jul/1995:24:00:00 -0400] "GET /h24.html HTTP/1.0" 200 1')
add('day00.example.com - - [00/Jul/1995:01:00:00 -0400] "GET /d00.html HTTP/1.0" 200 1')
add('day32.example.com - - [32/Jul/1995:01:00:00 -0400] "GET /d32.html HTTP/1.0" 200 1')
add('status4.example.com - - [01/Jul/1995:01:00:00 -0400] "GET /s4.html HTTP/1.0" 2000 1')
add('statusalpha.example.com - - [01/Jul/1995:01:00:00 -0400] "GET /sa.html HTTP/1.0" 20a 1')
add('noquote.example.com - - [01/Jul/1995:01:00:00 -0400] GET /nq.html HTTP/1.0 200 1')
add('notz.example.com - - [01/Jul/1995:01:00:00] "GET /ntz.html HTTP/1.0" 200 1')

OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_bytes(b"\n".join(lines) + b"\n")
print("wrote %d lines to %s" % (len(lines), OUT))
