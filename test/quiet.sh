#!/bin/bash
# The quiet period: the same tests, run again and again with nothing changed,
# until a stretch passes with no new defect (tc-8lx).
#
#   test/quiet.sh                 cycles until one fails, or until STOP exists
#   CYCLES=3 test/quiet.sh        three cycles
#   SHARED_FOR=2h test/quiet.sh   a longer two-proxy store run per cycle
#
# One cycle, on the Docker test box, from this working tree:
#
#   1. every in-node suite, with the live cache in verify mode (quick.sh)
#   2. the fuzzer, ten rounds of 120 operations from a seed never used before
#   3. the host suites (boxhostsweep.sh): failover, rollback, restore, chaos
#   4. two applications through two proxies for SHARED_FOR (store/shared.sh)
#
# Steps 1 and 3 are what a sweep runs. Steps 2 and 4 are what makes a repeat
# worth anything: a sweep run twice asks the same questions twice, and the
# fuzzer's seed and the shops' timing do not.
#
# It stops at the first failure and copies that step's logs aside on the box
# before anything else can clear them. A failure is a lead to investigate, not
# a count: it joins docs/production-readiness.md only under that file's rule.
# Every cycle appends one line to $LOG, which is the record of the period.
set -uo pipefail
cd "$(dirname "$0")/.."

BOX=${BOX:-$(cat .box 2>/dev/null)}
: "${BOX:?set BOX to the Docker test box as user@host, or write it to .box}"
NODE=${NODE:-thermocline-zelmario-node0}
CYCLES=${CYCLES:-0}            # 0 means until a failure or STOP
SHARED_FOR=${SHARED_FOR:-1h}
FUZZ_ROUNDS=${FUZZ_ROUNDS:-10}
FUZZ_OPS=${FUZZ_OPS:-120}
LOG=${LOG:-test/quiet.log}
STOP=${STOP:-test/quiet.stop}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

rsh() { local i; for i in 1 2 3; do ssh -o ConnectTimeout=10 "$BOX" "$@" && return 0; sleep 3; done; return 1; }
# A long step runs detached on the box and leaves its status in a file. rsh
# retries a command whose ssh dropped, so an hour-long step run through it was
# started three times when this host slept on 2026-12-11, and the cycle failed
# with a clean shop. Poll for the status instead.
rlong() {
  local name=$1; shift
  rsh "rm -f ~/$name.rc; setsid nohup bash -c '( $* ); echo \$? > ~/$name.rc' </dev/null >/dev/null 2>&1 &" || return 1
  until rsh "test -f ~/$name.rc"; do sleep 30; done
  return "$(rsh "cat ~/$name.rc")"
}
say() { echo "$(date -u +%FT%TZ) $*" | tee -a "$LOG"; }

# The in-node list is psweep's own default, read from the script so the two
# cannot drift apart.
INNODE=$(sed -n '/^SUITES=\${SUITES:-"/,/"}/p' test/psweep.sh | sed 's/^SUITES=\${SUITES:-"//; s/"}$//' | tr -s ' \n' ' ')
[ -n "$INNODE" ] || { echo "quiet: could not read psweep's suite list"; exit 2; }

keep() { # keep <what>: copy the failed step's logs aside on the box
  local tag="quiet-$(date -u +%m%d-%H%M)-$1"
  rsh "docker exec $NODE sh -c 'for d in /root/quick /root/quietfuzz /root/sharedlog /root/w*; do [ -e \$d ] && cp -r \$d /root/keep-$tag-\$(basename \$d); done'; cp -r /tmp/hostsweep ~/keep-$tag-hostsweep 2>/dev/null; cp ~/quiet-shared.out ~/keep-$tag-shared.out 2>/dev/null" || true
  say "FAILED cycle $c step $1 at $(git rev-parse --short HEAD); logs kept on $BOX as keep-$tag-*"
  exit 1
}

# The box is shared with the benchmarks. On 2026-12-10 the first cycle ran with
# the plgm rig still applied from the day before (archive nodes at 2 CPUs and
# 3GiB): node2's mongod was OOM-killed mid-sweep and every index build waited on
# it. Neither is a finding, so each cycle first checks the box is the test box.
preflight() {
  local bad
  bad=$(rsh 'ls ~/plgm-out/unshape.saved 2>/dev/null
    for n in 1 2 3 4 5; do
      m=$(docker inspect -f "{{.HostConfig.Memory}}" thermocline-zelmario-node$n)
      [ "$m" = 0 ] || [ "$m" -ge 8000000000 ] || echo "node$n memory limit $m"
    done
    for s in "172.18.0.2:27017,172.18.0.3:27017,172.18.0.4:27017/?replicaSet=rsCold" "172.18.0.5:27017,172.18.0.6:27017,172.18.0.7:27017/?replicaSet=rsHot"; do
      docker exec '"$NODE"' mongosh --quiet "mongodb://dba:secret@$s&authSource=admin" --eval \
        "rs.status().members.filter(m => m.health != 1 || !/PRIMARY|SECONDARY/.test(m.stateStr)).forEach(m => print(m.name, m.stateStr))" 2>&1
    done')
  [ -z "$bad" ] && return 0
  say "BOX NOT READY before cycle $c, not a finding: $(echo $bad)"
  exit 3
}

say "START at $(git rev-parse --short HEAD), shared for $SHARED_FOR, fuzz $FUZZ_ROUNDS x $FUZZ_OPS"
c=0
while :; do
  c=$((c + 1))
  [ -e "$STOP" ] && { rm -f "$STOP"; say "STOPPED before cycle $c"; exit 0; }
  [ "$CYCLES" -gt 0 ] && [ "$c" -gt "$CYCLES" ] && { say "DONE $CYCLES cycles"; exit 0; }
  preflight
  T0=$(date +%s)

  # 1. In-node suites, live cache verified.
  LIVE=1 test/quick.sh $INNODE > "$WORK/sweep.out" 2>&1
  rc=$?
  sweep=$(grep -E '^checks:' "$WORK/sweep.out" | tail -1)
  live=$(grep -E '^live cache:' "$WORK/sweep.out" | tail -1)
  [ $rc = 0 ] || { cat "$WORK/sweep.out" | tail -60; keep sweep; }

  # 2. The fuzzer from a new seed. quick.sh has just shipped psweep, the suite
  # and the binary into the node, so this runs the same build.
  seed=$(( $(date +%s) % 1000000 ))
  # Detached in the node and polled, so a dropped ssh cannot kill it.
  rsh "docker exec $NODE rm -rf /root/quietfuzz &&
       docker exec -d $NODE bash -c 'TC_SEED=$seed TC_ROUNDS=$FUZZ_ROUNDS TC_OPS=$FUZZ_OPS SUITE_TIMEOUT=90m OUT=/root/quietfuzz WORKERS=1 SUITES=testfuzz bash /root/psweep.sh > /root/quietfuzz.out 2>&1'" ||
    keep fuzz-start
  sleep 20
  until rsh "docker exec $NODE grep -q '^PSWEEP DONE' /root/quietfuzz/summary.txt 2>/dev/null"; do sleep 30; done
  fuzz=$(rsh "docker exec $NODE grep -E '^checks:' /root/quietfuzz/summary.txt" 2>/dev/null)
  rsh "docker exec $NODE grep -q '^PSWEEP DONE' /root/quietfuzz/summary.txt" &&
    ! rsh "docker exec $NODE grep -qE 'FAIL [1-9]|TIMED OUT|MISSING|no tally|SETUP FAILED' /root/quietfuzz/summary.txt" ||
    { rsh "docker exec $NODE cat /root/quietfuzz/summary.txt"; keep "fuzz-seed$seed"; }

  # 3. Host suites.
  test/boxhostsweep.sh > "$WORK/host.out" 2>&1
  rc=$?
  host=$(grep -E '^checks:' "$WORK/host.out" | tail -1)
  [ $rc = 0 ] || { tail -40 "$WORK/host.out"; keep host; }

  # 4. Two applications through two proxies. boxhostsweep has just shipped this
  # tree, with bin/store, to the box.
  rlong quiet-shared "cd ~/thermocline && NODE=$NODE FOR=$SHARED_FOR bash test/store/shared.sh > ~/quiet-shared.out 2>&1"
  rc=$?
  ops=$(rsh "grep -hoE '[0-9]+ operations' ~/quiet-shared.out | tail -2 | tr '\n' ' '" 2>/dev/null)
  [ $rc = 0 ] || { rsh "grep -E 'VIOLATION|FAIL|ERROR|panic' ~/quiet-shared.out | head -20"; keep shared; }

  say "CLEAN cycle $c in $(( ($(date +%s) - T0) / 60 ))m: sweep ${sweep#checks: } | ${live#live cache: } | fuzz seed $seed ${fuzz#checks: } | host ${host#checks: } | shared $SHARED_FOR ${ops:-?}"
done
