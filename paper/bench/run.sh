#!/bin/bash
# run.sh <tool> <workload> <param> <rep>
# One run in a fresh R process inside the benchmark cgroup (setup_cgroup.sh),
# after dropping the page cache. GNU time gives wall time and peak RSS; a
# poller on the run's temporary directory gives peak temporary disk.
BENCH=${BENCH:-$(cd "$(dirname "$0")" && pwd)}
CG=/sys/fs/cgroup/vbench
tool=$1; wl=$2; param=$3; rep=$4
id="${tool}_${wl}_${param}_${rep}"
cfg="${tool}_${wl}_${param}"
mkdir -p $BENCH/results; touch $BENCH/results/runs.jsonl
if grep -q "\"id\":\"${id}\"" $BENCH/results/runs.jsonl; then echo "$id DONE"; exit 0; fi
if [ "$rep" -gt 1 ]; then
  if grep -q "\"id\":\"${cfg}_1\".*\"exit\":\"EXIT 137\"" $BENCH/results/runs.jsonl; then
    echo "$id SKIPPED"; exit 0
  fi
  if [ "$(python3 $BENCH/skipcheck.py $BENCH/results/runs.jsonl $cfg $rep)" = "skip" ]; then echo "$id SKIPPED-LONG"; exit 0; fi
fi
work=$BENCH/work/$id; rm -rf "$work"; mkdir -p "$work/tmp" "$work/out"
sync; echo 3 > /proc/sys/vm/drop_caches
cd $BENCH
( echo $BASHPID > $CG/cgroup.procs
  TMPDIR=$work/tmp /usr/bin/time -f "TIME %e %M" -o $work/time.txt \
    timeout ${TIMEOUT:-3600} Rscript bench_one.R $tool $wl $param $work/out > $work/stdout.txt 2> $work/stderr.txt; echo "EXIT $?" > $work/exit.txt ) &
pid=$!
maxtmp=0
while kill -0 $pid 2>/dev/null; do
  s=$(du -sb $work/tmp 2>/dev/null | cut -f1); [ -n "$s" ] && [ "$s" -gt "$maxtmp" ] && maxtmp=$s
  sleep 0.5
done
wait $pid
res=$(grep '^RESULT' $work/stdout.txt | sed 's/^RESULT //')
t=$(grep '^TIME' $work/time.txt | tail -1)
ex=$(cat $work/exit.txt)
outsz=$(du -sb $work/out | cut -f1)
echo "{\"id\":\"$id\",\"rep\":$rep,\"time\":\"$t\",\"exit\":\"$ex\",\"maxtmp\":$maxtmp,\"outsz\":$outsz,\"res\":${res:-null}}" >> results/runs.jsonl
grep -v "duckdb_storage\|shared_home\|re-downloaded\|Secrets\|removed when\|assumes that they\|are planar\|s2) switched" $work/stderr.txt | tail -c 1500 > results/stderr_$id.txt
rm -rf "$work"
echo "$(date +%H:%M:%S) $id $t $ex tmp=$maxtmp"
