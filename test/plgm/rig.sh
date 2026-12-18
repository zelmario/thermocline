#!/bin/bash
# Percona Load Generator for MongoDB (plgm, v7.4.0 or later) on the Docker test
# box: the existing cluster alone against the same cluster adopted by
# Thermocline. Not a suite, a measurement.
#
#   MODE=shape bash test/plgm/rig.sh       same CPU, memory and IOPS for every member of both sets
#   MODE=load RECORDS=20000000 bash ...    once: seed the archive, dated over three years
#   ARM=alone bash test/plgm/rig.sh        runs against rsCold directly
#   ARM=tc bash test/plgm/rig.sh           runs through a fresh router, the fast tier empty
#   MODE=warm bash test/plgm/rig.sh        fill the fast tier with the last AGE, for KEEPHOT=1
#   ARM=tc KEEPHOT=1 bash ...              runs on that, not on an empty fast tier
#   MODE=unshape bash test/plgm/rig.sh     put the limits and priorities back
#   COLD_CPUS= COLD_MEM= COLD_IOPS= COLD_CACHE= HOT_CPUS= HOT_MEM= HOT_IOPS= MODE=shape ...
#                                          a limit per tier, for an outgrown archive
#   COLD_POOL=32 ARM=tc ...                the router at most 32 connections per archive member
#   ARCHIVE_READS=32 ARM=tc ...            router.archive_read_concurrency: 32
#   ARCHIVE_WAIT=15s ARM=tc ...            router.archive_wait: 15s
#   FEEDER_V=1 ARM=tc ...                  the feeder at debug, which logs its mirroring pace
#   ROUTER_V=1 ARM=tc ...                  the router at debug, which says why a read did not merge
#   DIST=recent RECENT=95 RECENT_WINDOW=30d ...
#                                          plgm v7.5.0's recent pattern: 95% of finds and
#                                          updates reach the last 30 days, the rest uniform;
#                                          RECENT_KIND=latest makes the newest of them the hottest
#
# The documents are orders of about 1.2KB with an int64 _id that grows with
# insertion (plgm's sequence key) and a created_at that follows it, so key 1 is
# three years old and the newest key is now. Finds and updates pick an _id by
# plgm's access pattern: latest (YCSB's, the newest key the hottest), recent
# (a fixed share in a recent window), or uniform as the control. Every
# operation is a point read or write by _id, which is how an application reads
# an order it knows.
#
# rsCold plays the existing cluster; rsHot is the fast tier added beside it.
# MODE=shape gives every data-bearing member of both sets the same CPU quota,
# memory limit (page cache included) and IOPS cap, and makes node1 and node3
# the primaries. node0 runs cline and stays unlimited, at priority 0.5 in rsCold (0 is refused while it is the primary).
# Thermocline adds a second set of the same size: that is the comparison, the
# old cluster alone against the old cluster plus a fast tier, with no change
# to the application.
#
# Every run first removes what earlier runs inserted and Thermocline's state,
# and empties the fast tier, unless KEEPHOT=1. Results in $OUT.
#
# Needs on the box: ~/plgm/plgm (built from the v7.4.0 tag, v7.5.0 for recent), mongosh in node0,
# bin/cline installed in node0.
set -u
cd "$(dirname "$0")"
MODE=${MODE:-run}
ARM=${ARM:-alone}
NODE=${NODE:-thermocline-zelmario-node0}
NODEIP=${NODEIP:-172.18.0.2}
PLGM=${PLGM:-$HOME/plgm/plgm}
RECORDS=${RECORDS:-20000000}
WORKERS=${WORKERS:-8 16 32 64}
SECS=${SECS:-180}
DIST=${DIST:-latest}
RECENT=${RECENT:-95}
RECENT_WINDOW=${RECENT_WINDOW:-30d}
RECENT_KIND=${RECENT_KIND:-uniform}
AGE=${AGE:-180d}
CPUS=${CPUS:-2}
MEM=${MEM:-4g}
IOPS=${IOPS:-2000}
OUT=${OUT:-$HOME/plgm-out}
COLD="mongodb://dba:secret@172.18.0.2:27017,172.18.0.3:27017,172.18.0.4:27017/?replicaSet=rsCold&authSource=admin"
HOT="mongodb://dba:secret@172.18.0.5:27017,172.18.0.6:27017,172.18.0.7:27017/?replicaSet=rsHot&authSource=admin"
RT="mongodb://dba:secret@$NODEIP:27802/?authSource=admin&directConnection=true"
DB=plgmbench
META=_thermocline_plgmbench
CFG=/root/plgmbench.yaml
X=${X:-/usr/local/bin/cline}
mkdir -p "$OUT"
t() { echo "$(date -u +%T) $*" | tee -a "$OUT/progress.out"; }
msh() { docker exec "$NODE" mongosh "$1" --quiet --eval "$2"; }

# Which container a member is, by its address.
cont() { case $1 in 172.18.0.2*) echo node0;; 172.18.0.3*) echo node1;; 172.18.0.4*) echo node2;;
  172.18.0.5*) echo node3;; 172.18.0.6*) echo node4;; 172.18.0.7*) echo node5;; esac; }
LIMITED="node1 node2 node3 node4 node5"

# io.max is written from a privileged container: the box user has no sudo.
iomax() { # iomax CONTAINER riops|max
  local id; id=$(docker inspect -f '{{.Id}}' "thermocline-zelmario-$1")
  local cg=/sys/fs/cgroup/system.slice/docker-$id.scope v="riops=$2 wiops=$2"
  docker run --rm --privileged -v /sys/fs/cgroup:/sys/fs/cgroup alpine sh -c \
    "for d in $(lsblk -no MAJ:MIN /dev/mapper/ubuntu--vg-ubuntu--lv | tr -d ' ') $(lsblk -dno MAJ:MIN /dev/nvme0n1 | tr -d ' '); do echo \"\$d $v\" > $cg/io.max; done"
}

# Primary by priority: node1 in rsCold (node0 at 0, it runs cline and is not
# limited), node3 in rsHot. P1/P3 are the priorities to set.
priorities() { # priorities COLD_PRIMARY_PRIO NODE0_PRIO HOT_PRIMARY_PRIO
  msh "$COLD" "const c = rs.conf(); c.members.forEach(m => { m.priority = m.host.startsWith('172.18.0.3') ? $1 : m.host.startsWith('172.18.0.2') ? $2 : 1 }); c.version++; printjson(rs.reconfig(c).ok)" >/dev/null
  msh "$HOT" "const c = rs.conf(); c.members.forEach(m => { m.priority = m.host.startsWith('172.18.0.5') ? $3 : 1 }); c.version++; printjson(rs.reconfig(c).ok)" >/dev/null
}
primary() { msh "$1" "print(db.hello().primary)" 2>/dev/null | tail -1; }

if [ "$MODE" = shape ]; then
  # What was there, so unshape puts it back rather than guessing.
  [ -f "$OUT/unshape.saved" ] || for c in $LIMITED; do
    echo "$c $(docker inspect -f '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.HostConfig.MemorySwap}}' thermocline-zelmario-$c)"
  done > "$OUT/unshape.saved"
  # Each tier can have its own: COLD_* for node1 and node2, HOT_* for node3 to
  # node5, both defaulting to CPUS, MEM and IOPS. An outgrown archive beside a
  # fast tier that is not is the shape Thermocline is for (OUTGROWN=1 below).
  for c in $LIMITED; do
    case $c in node1|node2) cc=${COLD_CPUS:-$CPUS} cm=${COLD_MEM:-$MEM} ci=${COLD_IOPS:-$IOPS};;
      *) cc=${HOT_CPUS:-$CPUS} cm=${HOT_MEM:-$MEM} ci=${HOT_IOPS:-$IOPS};; esac
    docker update --cpus "$cc" --memory "$cm" --memory-swap "$cm" "thermocline-zelmario-$c" >/dev/null || { t "shape: docker update $c failed"; exit 3; }
    iomax "$c" "$ci"
  done
  # The archive's WiredTiger cache, at run time: a restart would take it back.
  if [ -n "${COLD_CACHE:-}" ]; then
    for ip in 172.18.0.3 172.18.0.4; do
      msh "mongodb://dba:secret@$ip:27017/?authSource=admin&directConnection=true" \
        "db.adminCommand({setParameter: 1, wiredTigerEngineRuntimeConfig: 'cache_size=$COLD_CACHE'}).ok" >/dev/null
    done
  fi
  priorities 2 0.5 2
  for _ in $(seq 60); do
    [ "$(primary "$COLD")" = 172.18.0.3:27017 ] && [ "$(primary "$HOT")" = 172.18.0.5:27017 ] && break; sleep 2
  done
  t "shape: archive ${COLD_CPUS:-$CPUS} CPUs ${COLD_MEM:-$MEM} ${COLD_IOPS:-$IOPS} IOPS cache ${COLD_CACHE:-default}; fast tier ${HOT_CPUS:-$CPUS} CPUs ${HOT_MEM:-$MEM} ${HOT_IOPS:-$IOPS} IOPS; primaries cold $(primary "$COLD") hot $(primary "$HOT")"
  exit 0
fi
if [ "$MODE" = unshape ]; then
  [ -f "$OUT/unshape.saved" ] || { t "unshape: nothing saved, nothing to put back"; exit 3; }
  # docker update cannot take a limit away: --cpus 0 leaves the limit as it
  # is and --memory-swap -1 is refused. A container that had none gets every
  # CPU of the host, and 30GB with 60GB of swap, as node1 and node2 had.
  while read -r c cpus mem swap; do
    [ "$cpus" = 0 ] && cpus=$(( $(nproc) * 1000000000 ))
    [ "$mem" = 0 ] && { mem=30g; swap=60g; }
    docker update --cpus "$(awk -v n="$cpus" 'BEGIN{print n/1e9}')" --memory "$mem" --memory-swap "$swap" "thermocline-zelmario-$c" >/dev/null ||
      t "unshape: docker update $c failed"
    iomax "$c" max
  done < "$OUT/unshape.saved"
  rm -f "$OUT/unshape.saved"
  priorities 1 1 1
  t "unshape: limits and priorities back"
  exit 0
fi

# plgm's config for one run. $1 workers, $2 seconds, $3 URI, $4 documents to
# seed (0: none, and the collection is left alone).
plgmcfg() {
  local seed=$4
  cat <<EOF
uri: "$3"
connection_params:
  auth_source: admin
  read_preference: primary
  max_pool_size: 512
default_workload: false
collections_path: "$PWD/${COLLS:-orders.json}"
queries_path: "$PWD/${QUERIES:-queries.json}"
insights_enabled: false
drop_collections: $([ "$seed" -gt 0 ] && echo true || echo false)
skip_seed: $([ "$seed" -gt 0 ] && echo false || echo true)
documents_count: $([ "$seed" -gt 0 ] && echo "$seed" || echo 1)
seed_concurrency: 8
seed_batch_size: 1000
concurrency: $1
duration: "${2}s"
access_pattern:
  kind: $DIST
$([ "$DIST" = recent ] && printf '  recent_window: %s\n  recent_traffic_percent: %s\n  recent_kind: %s\n' "$RECENT_WINDOW" "$RECENT" "$RECENT_KIND")
find_percent: ${FIND_PCT:-85}
update_percent: ${UPDATE_PCT:-10}
insert_percent: ${INSERT_PCT:-5}
aggregate_percent: ${AGG_PCT:-0}
delete_percent: 0
bulk_insert_percent: 0
EOF
}
# rsCold's URI names its set; plgm wants the set name apart.
coldcfg() { plgmcfg "$@" | sed '/auth_source/a\  replicaset_name: "rsCold"'; }

if [ "$MODE" = load ]; then
  t "load: seeding $RECORDS orders into rsCold $DB.orders"
  coldcfg 8 5 "$COLD" "$RECORDS" > "$OUT/load.yaml"
  "$PLGM" "$OUT/load.yaml" > "$OUT/load.out" 2>&1 || { t "load: plgm failed, see load.out"; exit 3; }
  msh "$COLD" "const c = db.getSiblingDB('$DB').orders, s = c.stats();
    print('load:', s.count, 'orders,', (s.size / 1e9).toFixed(1) + 'GB data,', (s.storageSize / 1e9).toFixed(1) + 'GB on disk;',
      'oldest', c.find().sort({_id: 1}).limit(1).next().created_at.toISOString(), 'newest', c.find().sort({_id: -1}).limit(1).next().created_at.toISOString())" |
    tee -a "$OUT/progress.out"
  exit 0
fi

# The node's daemons, for this collection only.
docker exec "$NODE" bash -c "sed -e 's/bigshop.orders/$DB.orders/' -e 's/_thermocline_dkb/$META/' \
  -e 's/date_field: \"at\"/date_field: \"created_at\"/' \
  -e 's/127.0.0.1:27800/$NODEIP:27802/' -e 's/127.0.0.1:27810/127.0.0.1:27812/' -e 's/127.0.0.1:6070/127.0.0.1:6072/' \
  -e 's/id: \"bench\"/id: \"plgmbench\"/' -e 's/max_staleness: .*/max_staleness: ${STALE:-0s}/' \
  -e 's/older_than: .*/older_than: $AGE/' -e 's/back: .*/back: $AGE/' \
  -e '/live_cache:/{n;s/enabled: .*/enabled: ${LIVE:-true}/}' /root/dkb/mode-cache.yaml > $CFG"
# OLDCFG=1 runs a release older than router.copy_up_reads, which refuses a
# config naming a key it does not know: 0.2.0, on its own default.
[ "${OLDCFG:-0}" = 1 ] && docker exec "$NODE" sed -i '/^ *copy_up_reads:/d' "$CFG"
# COLD_POOL caps the router's connections to each archive member, through the
# URI's maxPoolSize, so archive reads beyond it wait in the router instead of
# queueing on the archive's disk beside the feeder's. The feeder keeps its own.
# ARCHIVE_READS sets router.archive_read_concurrency, which bounds only the
# application's reads of the archive.
CFGR=$CFG
if [ -n "${COLD_POOL:-}${ARCHIVE_READS:-}${ARCHIVE_WAIT:-}" ]; then
  CFGR=/root/plgmbench-router.yaml
  docker exec "$NODE" bash -c "cp $CFG $CFGR"
  [ -n "${COLD_POOL:-}" ] && docker exec "$NODE" bash -c "sed -i '4s|authSource=admin\"|authSource=admin\&maxPoolSize=$COLD_POOL\"|' $CFGR"
  [ -n "${ARCHIVE_READS:-}" ] && docker exec "$NODE" bash -c "sed -i 's|^router:\$|router:\n  archive_read_concurrency: $ARCHIVE_READS|' $CFGR"
  [ -n "${ARCHIVE_WAIT:-}" ] && docker exec "$NODE" bash -c "sed -i 's|^router:\$|router:\n  archive_wait: $ARCHIVE_WAIT|' $CFGR"
  docker exec "$NODE" bash -c "grep -n 'maxPoolSize\|archive_read_concurrency\|archive_wait' $CFGR" | tee -a "$OUT/progress.out"
fi
stopAll() { docker exec "$NODE" bash -c "for p in \$(pgrep -f '^$X (router|feeder|evictor|warmer) --config /root/plgmbench'); do kill \$p; done"; sleep 2; }
stopAll
trap stopAll EXIT

# Reset: what earlier runs inserted, from both tiers; Thermocline's state and
# the fast tier unless KEEPHOT=1. plgm's updates only change status, which no
# run reads back, so they stay.
msh "$COLD" "print('reset: removed', db.getSiblingDB('$DB').orders.deleteMany({_id: {\$gt: $RECORDS}}).deletedCount, 'orders inserted by earlier runs')" | tee -a "$OUT/progress.out"
if [ "${KEEPHOT:-0}" = 1 ] && [ "$MODE" != warm ]; then
  msh "$HOT" "db.getSiblingDB('$DB').orders.deleteMany({_id: {\$gt: $RECORDS}})" >/dev/null
  HOTN=$(msh "$HOT" "print(db.getSiblingDB('$DB').orders.estimatedDocumentCount())")
  [ "${HOTN:-0}" -gt 0 ] || { t "KEEPHOT=1 but the fast tier holds nothing; run MODE=warm first"; exit 3; }
  t "the fast tier holds $HOTN orders"
else
  msh "$COLD" "db.getSiblingDB('$META').dropDatabase()" >/dev/null
  msh "$HOT" "for (const n of ['$DB', '$META']) db.getSiblingDB(n).dropDatabase()" >/dev/null
fi

start() { # start the daemons; adopt the namespace on a fresh start
  local t0; t0=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  docker exec -d "$NODE" bash -c "$X feeder --config $CFG --log-file /root/plgmbench-f.log ${FEEDER_V:+-v}"
  sleep 3
  docker exec -d "$NODE" bash -c "$X router --config $CFGR --log-file /root/plgmbench-r.log ${ROUTER_V:+-v}"
  for _ in $(seq 30); do msh "$RT" "db.adminCommand({ping: 1}).ok" 2>/dev/null | grep -q 1 && break; sleep 1; done
  if [ "${KEEPHOT:-0}" != 1 ] || [ "$MODE" = warm ]; then
    docker exec "$NODE" $X watermark --config $CFG --ns $DB.orders --complete-from "$t0" >> "$OUT/watermark.out" 2>&1
  fi
  # plgm opens with a read of the key range, which the router answers from the
  # archive only once mirroring has caught up. A reset that deleted the last
  # run's inserts from the fast tier leaves the feeder that many deletes
  # behind, and the read was refused at five seconds. Both ends: the newest
  # key the fast tier answers alone, the oldest only the archive holds.
  local ready=
  for _ in $(seq 120); do
    msh "$RT" "const c = db.getSiblingDB('$DB').orders; print(c.find({}, {_id: 1}).sort({_id: -1}).limit(1).toArray().length + c.find({}, {_id: 1}).sort({_id: 1}).limit(1).toArray().length)" 2>/dev/null | grep -qx 2 && { ready=1; break; }
    sleep 5
  done
  [ -n "$ready" ] || t "start: the router still refuses a read of the key range after ten minutes"
  # The reset's deletes reach the archive as tombstones, and the evictor
  # raises its _id ceiling over them, while plgm inserts from RECORDS+1 again:
  # every insert was below the ceiling and asked the archive (id_checks_skipped
  # 0), where an application whose _ids grow skips that read. Once mirroring
  # has caught up, the tombstones go and the ceiling comes back to RECORDS,
  # before the evictor starts and raises it from there.
  if [ -n "$ready" ] && [ "${KEEPHOT:-0}" = 1 ] && [ "$MODE" != warm ]; then
    msh "$COLD" "db.getSiblingDB('$DB').orders.deleteMany({_id: {\$gt: $RECORDS}}); db.getSiblingDB('$META').watermarks.updateOne({_id: '$DB.orders', 'idCeiling.number': {\$gt: $RECORDS}}, {\$set: {'idCeiling.number': NumberLong($RECORDS)}})" >/dev/null
  fi
  docker exec -d "$NODE" bash -c "$X evictor --config $CFG --log-file /root/plgmbench-e.log"
}

if [ "$MODE" = warm ]; then
  start
  docker exec -d "$NODE" bash -c "$X warmer --config $CFG --log-file /root/plgmbench-w.log"
  t "warm: filling the fast tier with the last $AGE"
  want=$(msh "$COLD" "print(db.getSiblingDB('$DB').orders.countDocuments({created_at: {\$gte: new Date(Date.now() - $(echo "$AGE" | tr -d d) * 86400000)}}))")
  for _ in $(seq 1440); do
    n=$(msh "$HOT" "print(db.getSiblingDB('$DB').orders.estimatedDocumentCount())")
    [ "${n:-0}" -ge "$((want * 99 / 100))" ] && break; sleep 30
  done
  t "warm: the fast tier holds $n of the $want orders in the last $AGE"
  exit 0
fi

# io: the primary's reads and writes so far, from its cgroup.
ioreads() { # ioreads CONTAINER -> rios
  local id; id=$(docker inspect -f '{{.Id}}' "thermocline-zelmario-$1")
  awk '{for (i = 2; i <= NF; i++) if ($i ~ /^rios=/) {sub("rios=", "", $i); s += $i}} END {print s + 0}' \
    "/sys/fs/cgroup/system.slice/docker-$id.scope/io.stat"
}
cpuns() { local id; id=$(docker inspect -f '{{.Id}}' "thermocline-zelmario-$1"); awk '$1=="usage_usec"{print $2}' "/sys/fs/cgroup/system.slice/docker-$id.scope/cpu.stat"; }

URI=$COLD
if [ "$ARM" = tc ]; then
  start
  URI=$RT
  t "tc: adopted, fast tier $([ "${KEEPHOT:-0}" = 1 ] && echo "kept, $HOTN orders" || echo empty), AGE $AGE"
fi
for w in $WORKERS; do
  L="$ARM${TAG:+-$TAG}${KEEPHOT:+-hot}-$DIST$([ "$DIST" = recent ] && echo "$RECENT${RECENT_KIND#uniform}")-w$w"
  if [ "$ARM" = tc ]; then plgmcfg "$w" "$SECS" "$URI" 0; else coldcfg "$w" "$SECS" "$URI" 0; fi > "$OUT/$L.yaml"
  r0=$(ioreads node1); h0=$(ioreads node3); c0=$(cpuns node1); hc0=$(cpuns node3); n0=$(cpuns node0)
  "$PLGM" "$OUT/$L.yaml" > "$OUT/$L.out" 2>&1
  rc=$?
  r1=$(ioreads node1); h1=$(ioreads node3); c1=$(cpuns node1); hc1=$(cpuns node3); n1=$(cpuns node0)
  sed 's/\x1b\[[0-9;]*m//g' "$OUT/$L.out" > "$OUT/$L.txt"
  rate=$(grep -m1 'Avg Rate:' "$OUT/$L.txt" | awk '{print $3}')
  lat=$(grep -E '^  (SELECT|INSERT|UPDATE|AGG) ' "$OUT/$L.txt" | awk '{printf "%s avg %s p99 %s; ", $1, $2, $10}')
  acc=$(grep -E 'Find match rate|Existing-record' "$OUT/$L.txt" | sed 's/^ *//' | tr '\n' ' ')
  age=$(grep -E 'Older than (30|365) days' "$OUT/$L.txt" | awk '{printf "%s>%sd ", $5, $3}')
  t "$L rc=$rc: $rate ops/s; $lat archive primary $(( (r1 - r0) / SECS )) reads/s, $(( (c1 - c0) / SECS / 10000 ))% CPU; fast primary $(( (h1 - h0) / SECS )) reads/s, $(( (hc1 - hc0) / SECS / 10000 ))% CPU; node0 $(( (n1 - n0) / SECS / 10000 ))% CPU; $acc; key age $age"
  # The next step continues from the highest key, as plgm reads it at start;
  # the inserts stay until the next rig run's reset.
  [ "$ARM" = tc ] && docker exec "$NODE" curl -s http://127.0.0.1:27812/api/snapshot > "$OUT/$L.snapshot.json"
done
t "done"
