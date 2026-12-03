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
#
# The documents are orders of about 1.2KB with an int64 _id that grows with
# insertion (plgm's sequence key) and a created_at that follows it, so key 1 is
# three years old and the newest key is now. Finds and updates pick an _id by
# plgm's access pattern: latest (YCSB's, the newest key the hottest) or
# uniform as the control. Every operation is a point read or write by _id,
# which is how an application reads an order it knows.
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
# Needs on the box: ~/plgm/plgm (built from the v7.4.0 tag), mongosh in node0,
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
X=/usr/local/bin/cline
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
  for c in $LIMITED; do
    docker update --cpus "$CPUS" --memory "$MEM" --memory-swap "$MEM" "thermocline-zelmario-$c" >/dev/null || { t "shape: docker update $c failed"; exit 3; }
    iomax "$c" "$IOPS"
  done
  priorities 2 0.5 2
  for _ in $(seq 60); do
    [ "$(primary "$COLD")" = 172.18.0.3:27017 ] && [ "$(primary "$HOT")" = 172.18.0.5:27017 ] && break; sleep 2
  done
  t "shape: $LIMITED at $CPUS CPUs, $MEM memory, $IOPS IOPS; primaries cold $(primary "$COLD") hot $(primary "$HOT")"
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
collections_path: "$PWD/orders.json"
queries_path: "$PWD/queries.json"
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
find_percent: 85
update_percent: 10
insert_percent: 5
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
stopAll() { docker exec "$NODE" bash -c "for p in \$(pgrep -f '^$X (router|feeder|evictor|warmer) --config $CFG'); do kill \$p; done"; sleep 2; }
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
  docker exec -d "$NODE" bash -c "$X feeder --config $CFG --log-file /root/plgmbench-f.log"
  sleep 3
  docker exec -d "$NODE" bash -c "$X router --config $CFG --log-file /root/plgmbench-r.log"
  for _ in $(seq 30); do msh "$RT" "db.adminCommand({ping: 1}).ok" 2>/dev/null | grep -q 1 && break; sleep 1; done
  if [ "${KEEPHOT:-0}" != 1 ] || [ "$MODE" = warm ]; then
    docker exec "$NODE" $X watermark --config $CFG --ns $DB.orders --complete-from "$t0" >> "$OUT/watermark.out" 2>&1
  fi
  docker exec -d "$NODE" bash -c "$X evictor --config $CFG --log-file /root/plgmbench-e.log"
  # plgm opens with a read of the key range, which the router answers from the
  # archive only once mirroring has caught up. A reset that deleted the last
  # run's inserts from the fast tier leaves the feeder that many deletes
  # behind, and the read was refused at five seconds.
  for _ in $(seq 120); do
    msh "$RT" "print(db.getSiblingDB('$DB').orders.find({}, {_id: 1}).sort({_id: -1}).limit(1).toArray().length)" 2>/dev/null | grep -qx 1 && return
    sleep 5
  done
  t "start: the router still refuses a read of the key range after ten minutes"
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
  L="$ARM${KEEPHOT:+-hot}-$DIST-w$w"
  if [ "$ARM" = tc ]; then plgmcfg "$w" "$SECS" "$URI" 0; else coldcfg "$w" "$SECS" "$URI" 0; fi > "$OUT/$L.yaml"
  r0=$(ioreads node1); h0=$(ioreads node3); c0=$(cpuns node1); hc0=$(cpuns node3); n0=$(cpuns node0)
  "$PLGM" "$OUT/$L.yaml" > "$OUT/$L.out" 2>&1
  rc=$?
  r1=$(ioreads node1); h1=$(ioreads node3); c1=$(cpuns node1); hc1=$(cpuns node3); n1=$(cpuns node0)
  sed 's/\x1b\[[0-9;]*m//g' "$OUT/$L.out" > "$OUT/$L.txt"
  rate=$(grep -m1 'Avg Rate:' "$OUT/$L.txt" | awk '{print $3}')
  lat=$(grep -E '^  (SELECT|INSERT|UPDATE) ' "$OUT/$L.txt" | awk '{printf "%s avg %s p99 %s; ", $1, $2, $10}')
  acc=$(grep -E 'Find match rate|Existing-record' "$OUT/$L.txt" | sed 's/^ *//' | tr '\n' ' ')
  age=$(grep -E 'Older than (30|365) days' "$OUT/$L.txt" | awk '{printf "%s>%sd ", $5, $3}')
  t "$L rc=$rc: $rate ops/s; $lat archive primary $(( (r1 - r0) / SECS )) reads/s, $(( (c1 - c0) / SECS / 10000 ))% CPU; fast primary $(( (h1 - h0) / SECS )) reads/s, $(( (hc1 - hc0) / SECS / 10000 ))% CPU; node0 $(( (n1 - n0) / SECS / 10000 ))% CPU; $acc; key age $age"
  # The next step continues from the highest key, as plgm reads it at start;
  # the inserts stay until the next rig run's reset.
  [ "$ARM" = tc ] && docker exec "$NODE" curl -s http://127.0.0.1:27812/api/snapshot > "$OUT/$L.snapshot.json"
done
t "done"
