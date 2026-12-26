#!/bin/bash
# Hadoop Streaming reducer (awk version of reducer.py).
# Input arrives sorted by country code; sum the 1s per country.
awk -F'\t' '
  $1 != current { if (current != "") print current "\t" total; current = $1; total = 0 }
  { total += $2 }
  END { if (current != "") print current "\t" total }'
