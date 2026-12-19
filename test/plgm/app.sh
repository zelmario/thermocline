#!/bin/bash
# The Percona Load Generator for MongoDB (plgm, v7.4.0 or later) on the Hetzner
# staging app node: the archive alone against the same archive adopted by
# Thermocline. test/plgm/stage.sh ships this and drives it; rig.sh is the same
# measurement on the Docker box, with the same orders.json and queries.json.
#
#   MODE=load RECORDS=40000000 bash app.sh     once: seed rsCold, dated over three years
#   MODE=alone bash app.sh                     a worker ladder against rsCold directly
#   MODE=warm bash app.sh                      fill the fast tier with the last AGE
#   MODE=tc KEEPHOT=1 bash app.sh              a ladder through a fresh router on that
#   MODE=tc bash app.sh                        the same on an empty fast tier
#   MODE=webui bash app.sh                     start plgm's Web UI on 127.0.0.1:9999
#   WEBUI=1 MODE=alone|tc bash app.sh          the ladder as one Concurrency Sweep in it
#
# Each step of the ladder runs SECS seconds at one of WORKERS concurrencies.
# Every run first removes what earlier runs inserted and Thermocline's state,
# and empties the fast tier unless KEEPHOT=1.
#
# The URIs come from /etc/thermocline/cline.yaml, which bootstrap.sh writes.
set -u
cd "$(dirname "$0")"
MODE=${MODE:-alone}
RECORDS=${RECORDS:-40000000}
WORKERS=${WORKERS:-16 32 64 128 256}
SECS=${SECS:-180}
DIST=${DIST:-latest}
AGE=${AGE:-30d}
OUT=${OUT:-/root/plgm-out}
PLGM=${PLGM:-/root/plgm}
X=${CLINE:-/usr/local/bin/cline}
DB=plgmbench
META=_thermocline_plgmbench
CFG=/root/plgmbench.yaml
mkdir -p "$OUT"
t() { echo "$(date -u +%T) $*" | tee -a "$OUT/progress.out"; }

uri() { awk -v s="$1:" '$1==s{f=1;next} f&&$1=="uri:"{gsub(/"/,"",$2);print $2;exit}' /etc/thermocline/cline.yaml; }
HOT=$(uri hot)
COLD=$(uri cold)
[ -n "$HOT" ] && [ -n "$COLD" ] || { echo "no URIs in /etc/thermocline/cline.yaml" >&2; exit 2; }
RT="mongodb://${COLD#mongodb://}"; RT="${RT%%@*}@127.0.0.1:27801/?authSource=admin&directConnection=true"
msh() { mongosh "$1" --quiet --eval "$2"; }

# plgm's config for one run: $1 workers, $2 seconds, $3 URI, $4 documents to
# seed (0: none, and the collection is left alone). A URI naming a set gets
# the set's name apart too, which plgm wants.
plgmcfg() {
  local seed=$4 rs
  rs=$(echo "$3" | sed -n 's/.*replicaSet=\([^&]*\).*/\1/p')
  cat <<EOF
uri: "$3"
connection_params:
  auth_source: admin
$([ -n "$rs" ] && echo "  replicaset_name: \"$rs\"")
  read_preference: primary
  max_pool_size: 1024
default_workload: false
collections_path: "$PWD/${COLLS:-orders.json}"
queries_path: "$PWD/${QUERIES:-queries.json}"
insights_enabled: false
drop_collections: $([ "$seed" -gt 0 ] && echo true || echo false)
skip_seed: $([ "$seed" -gt 0 ] && echo false || echo true)
documents_count: $([ "$seed" -gt 0 ] && echo "$seed" || echo 1)
seed_concurrency: 16
seed_batch_size: 1000
concurrency: $1
duration: "${2}s"
access_pattern:
  kind: $DIST
find_percent: ${FIND_PCT:-85}
update_percent: ${UPDATE_PCT:-10}
insert_percent: ${INSERT_PCT:-5}
aggregate_percent: ${AGG_PCT:-0}
delete_percent: 0
bulk_insert_percent: 0
EOF
}

health() {
  msh "$1" '
    const s = rs.status(), p = s.members.find(m => m.stateStr === "PRIMARY");
    const bad = s.members.filter(m => !["PRIMARY", "SECONDARY"].includes(m.stateStr) ||
      (p && (p.optimeDate - m.optimeDate) > 60000)).map(m => m.name + " " + m.stateStr);
    print(p && bad.length === 0 ? "ok" : "unhealthy: " + (p ? bad.join(", ") : "no primary"))'
}

if [ "$MODE" = load ]; then
  t "load: seeding $RECORDS orders into rsCold $DB.orders"
  plgmcfg 8 5 "$COLD" "$RECORDS" > "$OUT/load.yaml"
  "$PLGM" "$OUT/load.yaml" > "$OUT/load.out" 2>&1 || { t "load: plgm failed, see load.out"; exit 3; }
  msh "$COLD" "const c = db.getSiblingDB('$DB').orders, s = c.stats();
    print('load:', s.count, 'orders,', (s.size / 1e9).toFixed(1) + 'GB data,', (s.storageSize / 1e9).toFixed(1) + 'GB on disk;',
      'oldest', c.find().sort({_id: 1}).limit(1).next().created_at.toISOString(), 'newest', c.find().sort({_id: -1}).limit(1).next().created_at.toISOString(),
      'indexes', c.getIndexes().map(i => i.name).join(','))" | tee -a "$OUT/progress.out"
  # A bulk load leaves the secondaries minutes behind: give them time to catch up.
  for i in $(seq 90); do h=$(health "$COLD"); [ "$h" = ok ] && break; sleep 10; done
  [ "$h" = ok ] || { t "load: rsCold is $h 15 minutes after the load"; exit 3; }
  t "load: rsCold healthy after $(( (i - 1) * 10 ))s"
  exit 0
fi

# plgm's own Web UI, so its dashboards show the runs: Live Metrics while a
# sweep goes, and Compare Runs with both arms on the same charts afterwards.
# It listens on 127.0.0.1 only; reach it with ssh -L 9999:127.0.0.1:9999.
# Its stored runs are what Compare Runs draws, so keep enough of them for two
# sweeps of five counts and a repeat (the default of 5 would drop the first).
API=http://127.0.0.1:${WEBUI_PORT:-9999}
webui() {
  pkill -f "^$PLGM --webui" ; sleep 1
  { plgmcfg 16 "$SECS" "mongodb://127.0.0.1:27801/" 0; echo "trend_history_runs: 50"; } > "$OUT/webui.yaml"
  # Its run history goes under the directory it starts in. Not `cd && setsid &`:
  # that backgrounds a subshell still holding this ssh session's output open.
  (cd "$OUT" && exec setsid nohup "$PLGM" --webui --webui-port "${WEBUI_PORT:-9999}" "$OUT/webui.yaml" > "$OUT/webui.log" 2>&1 < /dev/null) > /dev/null 2>&1 &
  for _ in $(seq 30); do curl -sf "$API/api/stats" > /dev/null && { t "webui: plgm answers on $API"; return 0; }; sleep 1; done
  t "webui: plgm did not answer on $API, see webui.log"; exit 3
}
if [ "$MODE" = webui ]; then
  webui
  exit 0
fi

# sweep: one Concurrency Sweep in plgm's Web UI, over WORKERS against URI,
# with the workload every ladder step uses, then waited on to its end. Each
# count runs SECS, with PAUSE between counts for the step before to settle.
sweep() {
  local label rs resp s last="" d
  # A started plgm keeps the last run's connection settings as the base of the
  # next: a sweep of rsCold left replicaset_name behind, and the next one, at
  # the router with directConnection, found no server ("Type: Single,
  # Servers: []"). A blank field cannot clear it, so plgm starts again from its
  # own config. Its stored runs are on disk and stay.
  webui
  [ "$MODE" = tc ] && ready
  label=${LABEL:-$([ "$MODE" = tc ] && echo "With Thermocline" || echo "Without Thermocline")}
  rs=$(echo "$URI" | sed -n 's/.*replicaSet=\([^&]*\).*/\1/p')
  local args=(-F uri="$URI" -F auth_source=admin -F default_workload=false -F skip_seed=true
    -F drop_collections=false -F documents_count=1 -F max_pool_size=1024
    -F collections_file=@orders.json -F queries_file=@queries.json
    -F load_profile_kind=sweep -F load_profile_sweep_workers="$(echo $WORKERS | tr ' ' ',')"
    -F duration="${SECS}s" -F interval_delay="${PAUSE:-45s}" -F access_pattern_kind="$DIST"
    -F find_percent=85 -F update_percent=10 -F insert_percent=5 -F delete_percent=0
    -F bulk_insert_percent=0 -F aggregate_percent=0 -F transaction_percent=0
    -F trend_run_label="$label")
  [ -n "$rs" ] && args+=(-F replicaset_name="$rs")
  resp=$(curl -s "${args[@]}" "$API/api/start")
  echo "$resp" > "$OUT/sweep-$MODE.start.json"
  echo "$resp" | grep -q '"status": *"error"' && { t "webui: the sweep did not start: $resp"; exit 3; }
  t "webui: sweep \"$label\" started over $WORKERS workers, ${SECS}s each"
  while :; do
    sleep 15
    s=$(curl -s "$API/api/stats" | python3 -c '
import json, sys
d = (json.load(sys.stdin) or {}).get("sweep") or {}
print(d.get("state", ""), "level", d.get("level", ""), "of", d.get("levels", ""), "workers", d.get("current_workers", ""), (d.get("message") or "")[:160])' 2>/dev/null)
    [ "$s" != "$last" ] && { t "webui: $s"; last=$s; }
    if [ "$MODE" = tc ]; then
      for d in feeder router evictor; do
        pgrep -f "^$X $d --config $CFG" > /dev/null || { t "webui: the $d stopped during the sweep"; curl -s -X POST "$API/api/stop" > /dev/null; exit 4; }
      done
    fi
    case "${s%% *}" in done) break;; stopped|failed) exit 4;; esac
  done
  [ "$MODE" = tc ] && curl -s http://127.0.0.1:27811/api/snapshot > "$OUT/sweep-tc${TAG:+-$TAG}.snapshot.json"
  curl -s "$API/api/run-history" > "$OUT/run-history.json"
}

stopAll() {
  for p in $(pgrep -f "^$X (router|feeder|evictor|warmer) --config $CFG"); do kill "$p"; done
  for _ in $(seq 50); do pgrep -f "^$X (router|feeder|evictor|warmer) --config $CFG" >/dev/null || return 0; sleep 0.2; done
  pkill -9 -f "^$X (router|feeder|evictor|warmer) --config $CFG"
}
stopAll
trap stopAll EXIT

for set in "$COLD" "$HOT"; do
  h=$(health "$set")
  [ "$h" = ok ] || { t "$MODE: a replica set is $h, not running"; exit 3; }
done

# Reset. plgm's updates only change status, which no run reads back, so they
# stay; its inserts take keys above RECORDS and go.
msh "$COLD" "print('reset: removed', db.getSiblingDB('$DB').orders.deleteMany({_id: {\$gt: $RECORDS}}).deletedCount, 'orders inserted by earlier runs')" |
  tee -a "$OUT/progress.out"
if [ "${KEEPHOT:-0}" = 1 ] && [ "$MODE" != warm ]; then
  msh "$HOT" "db.getSiblingDB('$DB').orders.deleteMany({_id: {\$gt: $RECORDS}})" >/dev/null
  HOTN=$(msh "$HOT" "print(db.getSiblingDB('$DB').orders.estimatedDocumentCount())")
  [ "${HOTN:-0}" -gt 0 ] || { t "KEEPHOT=1 but the fast tier holds nothing; run MODE=warm first"; exit 3; }
  t "the fast tier holds $HOTN orders"
else
  msh "$COLD" "db.getSiblingDB('$META').dropDatabase()" >/dev/null
  msh "$HOT" "for (const n of ['$DB', '$META']) db.getSiblingDB(n).dropDatabase()" >/dev/null
fi
sleep "${SETTLE:-30}"

case "${LIVE:-true}" in 0|false|no) LIVEB=false;; *) LIVEB=true;; esac
cat > "$CFG" <<EOF
hot:
  uri: "$HOT"
cold:
  uri: "$COLD"
log:
  file: ""
meta:
  db: "$META"
feeder:
  id: "plgmbench"
  namespaces:
    - "$DB.orders"
  checkpoint_every: 5s
evictor:
  rate: 5000
  batch_size: 500
  max_feeder_lag: 30s
  backoff:
    min_oplog_window: 0s
  rules:
    - ns: "$DB.orders"
      older_than: $AGE
      date_field: "created_at"
warmer:
  rate: 100000
  batch_size: 1000
  min_free_disk: 0.1
  backoff:
    min_oplog_window: 0s
  rules:
    - ns: "$DB.orders"
      back: $AGE
      date_field: "created_at"
router:
  listen: "127.0.0.1:27801"
  dashboard: "127.0.0.1:27811"
  pprof: "127.0.0.1:6060"
  completeness: archive
  freshness: strict
  # always copies up every document a read misses, the ones older than the
  # rule too, which the evictor then takes back: 673,689 copy-ups in nine
  # minutes on 2026-12-04, and the feeder fell behind reading them.
  copy_up_reads: ${COPYUP:-repeated}
  archive_read_concurrency: ${ARCHIVE_READS:-0}
  privileges_ttl: ${PRIV_TTL:-1s}
  archive_reads_from: ${ARCHIVE_FROM:-primary}
  live_cache:
    enabled: $LIVEB
    max_staleness: ${STALE:-0s}
    stream_from: secondary
$([ -n "${TPR:-}" ] && echo "    tiered_point_reads: $TPR")
EOF

# OLDCFG=1 runs a release older than these keys, which refuses a config naming
# one it does not know: 0.2.0 had none of the three, and copy_up_reads goes too
# so it runs on its own default, as it shipped.
[ "${OLDCFG:-0}" = 1 ] && sed -i '/^ *\(archive_read_concurrency\|privileges_ttl\|archive_reads_from\|copy_up_reads\):/d' "$CFG"

start() {
  local t0; t0=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  setsid nohup $X feeder --config $CFG --log-file "$OUT/feeder.log" ${FEEDER_PPROF:+--pprof $FEEDER_PPROF} ${FEEDER_V:+-v} >/dev/null 2>&1 < /dev/null &
  sleep 3
  setsid nohup $X router --config $CFG --log-file "$OUT/router.log" >/dev/null 2>&1 < /dev/null &
  for _ in $(seq 60); do msh "$RT" "db.adminCommand({ping: 1}).ok" 2>/dev/null | grep -q 1 && break; sleep 1; done
  if [ "${KEEPHOT:-0}" != 1 ] || [ "$MODE" = warm ]; then
    $X watermark --config $CFG --ns $DB.orders --complete-from "$t0" >> "$OUT/watermark.out" 2>&1 ||
      { t "cline watermark failed, see watermark.out"; exit 3; }
  fi
  setsid nohup $X evictor --config $CFG --log-file "$OUT/evictor.log" >/dev/null 2>&1 < /dev/null &
  ready
}
# plgm opens with a read of the key range, which the router answers from the
# archive only once mirroring has caught up: with the reset's deletes at start,
# and with the step before between steps.
ready() {
  local w0; w0=$(date +%s)
  for _ in $(seq 120); do
    msh "$RT" "print(db.getSiblingDB('$DB').orders.find({}, {_id: 1}).sort({_id: -1}).limit(1).toArray().length)" 2>/dev/null |
      grep -qx 1 && { [ $(( $(date +%s) - w0 )) -gt 5 ] && t "ready: mirroring caught up in $(( $(date +%s) - w0 ))s"; return; }
    sleep 5
  done
  t "ready: the router still refuses a read of the key range after ten minutes"; exit 3
}

if [ "$MODE" = warm ]; then
  start
  W0=$(date +%s)
  t "warm: filling the fast tier with the last $AGE"
  $X warmer --config $CFG --log-file "$OUT/warmer.log" > "$OUT/warmer.out" 2>&1 ||
    { t "warm: the warmer failed, see warmer.log"; exit 3; }
  want=$(msh "$COLD" "print(db.getSiblingDB('$DB').orders.countDocuments({created_at: {\$gte: new Date(Date.now() - $(echo "$AGE" | tr -d d) * 86400000)}}))")
  t "warm: $(( $(date +%s) - W0 ))s, the fast tier holds $(msh "$HOT" "print(db.getSiblingDB('$DB').orders.estimatedDocumentCount())") of the $want orders in the last $AGE"
  exit 0
fi

URI=$COLD
if [ "$MODE" = tc ]; then
  start
  URI=$RT
  t "tc: adopted, fast tier $([ "${KEEPHOT:-0}" = 1 ] && echo "kept, $HOTN orders" || echo empty), AGE $AGE, live cache $LIVEB"
fi
if [ "${WEBUI:-0}" = 1 ]; then
  sweep
  t "done"
  exit 0
fi
for w in $WORKERS; do
  L="$MODE${KEEPHOT:+-hot}-$DIST-w$w${TAG:+-$TAG}"
  [ "$MODE" = tc ] && ready
  plgmcfg "$w" "$SECS" "$URI" 0 > "$OUT/$L.yaml"
  "$PLGM" "$OUT/$L.yaml" > "$OUT/$L.out" 2>&1
  rc=$?
  sed 's/\x1b\[[0-9;]*m//g' "$OUT/$L.out" > "$OUT/$L.txt"
  rate=$(grep -m1 'Avg Rate:' "$OUT/$L.txt" | awk '{print $3}')
  lat=$(grep -E '^  (SELECT|INSERT|UPDATE|AGG) ' "$OUT/$L.txt" | awk '{printf "%s avg %s p99 %s; ", $1, $2, $10}')
  acc=$(grep -E 'Find match rate|Existing-record' "$OUT/$L.txt" | sed 's/^ *//' | tr '\n' ' ')
  errs=$(grep -ciE 'error|fail' "$OUT/$L.txt")
  extra=""
  if [ "$MODE" = tc ]; then
    curl -s http://127.0.0.1:27811/api/snapshot > "$OUT/$L.snapshot.json"
    extra="; router $(python3 -c '
import json, sys
c = json.load(open(sys.argv[1])).get("counters", {})
print(" ".join(f"{k}={c.get(k)}" for k in ("commands", "from_archive", "copied_up", "refused", "live_hits", "live_misses", "live_fills", "live_fills_fast_only")))' "$OUT/$L.snapshot.json" 2>&1)"
    for d in feeder router evictor; do
      pgrep -f "^$X $d --config $CFG" >/dev/null || { t "$L: the $d stopped during the run"; exit 4; }
    done
  fi
  t "$L rc=$rc: $rate ops/s; $lat$acc; error lines $errs$extra"
done
t "done"
