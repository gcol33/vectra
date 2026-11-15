#!/bin/bash
# run_stage.sh <script.R>: one stage in a fresh R process inside the benchmark
# cgroup, after dropping the page cache. Records wall time, peak RSS, the peak
# size of the temporary directory, and the stage's RESULT line.
s=$1; name=$(basename $s .R)
CG=/sys/fs/cgroup/vbench
cd ${CASE:-/case}
grep -q "\"stage\":\"$name\".*\"exit\":0" stages.jsonl 2>/dev/null && { echo "$name DONE"; exit 0; }
tmp=$PWD/tmp_$name; rm -rf $tmp; mkdir -p $tmp
sync; echo 3 > /proc/sys/vm/drop_caches
( echo $BASHPID > $CG/cgroup.procs
  TMPDIR=$tmp /usr/bin/time -f "TIME %e %M" -o time_$name.txt Rscript $s > log_$name.txt 2>&1; echo $? > exit_$name.txt ) &
pid=$!; maxtmp=0
while kill -0 $pid 2>/dev/null; do s2=$(du -sb $tmp 2>/dev/null | cut -f1); [ -n "$s2" ] && [ "$s2" -gt "$maxtmp" ] && maxtmp=$s2; sleep 1; done
wait $pid
res=$(grep '^RESULT' log_$name.txt | tail -1 | sed 's/^RESULT //')
echo "{\"stage\":\"$name\",\"time\":\"$(tail -1 time_$name.txt)\",\"exit\":$(cat exit_$name.txt),\"maxtmp\":$maxtmp,\"result\":\"$res\"}" >> stages.jsonl
rm -rf $tmp
tail -1 stages.jsonl
