#!/bin/bash
# Hadoop Streaming mapper (awk version of mapper.py).
# The stock apache/hadoop image (CentOS 7) has no Python, so the streaming
# job runs this shell/awk version; mapper.py is the same logic in Python and
# is what the notebook demonstrates.
# Emit: FIPS country code (field 54) <tab> 1, for well-formed rows only.
awk -F'\t' 'NF == 61 && $54 != "" { print $54 "\t1" }'
