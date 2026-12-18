#!/bin/bash
cd "$(dirname "$0")"
b=2000000
cpu(){ ps -o cputimes= -p $(pgrep -f "tigerbeetle start") ; }
for cl in 1 16 64 256; do
  c0=$(cpu); ./tbbench -clients $cl -secs 10 -base $b -retry 500 2>&1 | grep -v "^charge:" | tr '\n' ' '; c1=$(cpu); echo " tb cpu $(( (c1-c0) ))s/10s"; b=$((b+5000000))
done
for cl in 16 64 256; do
  c0=$(cpu); ./tbbench -clients $cl -secs 10 -base $b -customers 1 -retry 200 2>&1 | grep -v "^charge:" | tr '\n' ' '; c1=$(cpu); echo " HOT tb cpu $(( (c1-c0) ))s/10s"; b=$((b+5000000))
done
for m in cycle cycle-shared; do for cl in 16 64 256; do
  c0=$(cpu); ./tbbench -mode $m -clients $cl -secs 10 -base $b 2>&1 | tail -1 | tr '\n' ' '; c1=$(cpu); echo " tb cpu $(( (c1-c0) ))s/10s"; b=$((b+5000000))
done; done
du -sh ${TB_DATA:-0_0.tigerbeetle}; echo RUN-DONE
