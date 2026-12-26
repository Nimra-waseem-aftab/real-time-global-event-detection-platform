#!/usr/bin/env python3
import sys
for line in sys.stdin:
    f = line.rstrip("\n").split("\t")
    if len(f) == 61 and f[53]:
        sys.stdout.write("%s\t1\n" % f[53])   # FIPS country code of the event
