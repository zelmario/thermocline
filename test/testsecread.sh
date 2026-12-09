#!/bin/bash
# router.archive_reads_from: secondary sends a point read of an archived
# document to a secondary of the archive, with afterClusterTime set to the
# archive's time when mirroring's position was read. The position is published
# after the flush it covers commits, so a member that has applied up to that
# time holds every write mirrored up to the position.
#
# The write that matters is a delete. Once mirroring has passed it, the point
# read no longer finds it in the fast tier's oplog window and trusts the
# archive's copy, which carries the tombstone. A secondary that has not applied
# the tombstone still holds the live document, and answering from it returns a
# document the application deleted.
#
# So one archive secondary is held still with fsyncLock, which keeps it
# answering reads and stops it applying writes, and eight archived documents
# are deleted. Each is then read once. A read sent to the held secondary must
# wait in afterClusterTime, give up after archive_wait, and be answered from
# the primary; a read sent to the other secondary sees the tombstone. Without
# afterClusterTime, about half the reads land on the held member and return the
# deleted document: all eight miss it one time in 256.
#
# One secondary, not both: with two of three members held, the feeder's flush
# commits wait for a majority that cannot form, and mirroring stops.
WDIR=${WDIR:-/root}
LOGDIR=${LOGDIR:-/var/log/cline}
PORT=${PORT:-27100}
DB=${DB:-shop}
DB2=${DB2:-wh}
META=${META:-_thermocline}
export TC_DB=$DB TC_DB2=$DB2 TC_META=$META
PDASH=$((PORT+10))
CFG=${CFG:-$WDIR/cline.yaml}
HOT=${HOT:-'mongodb://dba:secret@172.24.0.5:27017,172.24.0.6:27017,172.24.0.7:27017/?replicaSet=rsHot&authSource=admin'}
COLD=${COLD:-'mongodb://dba:secret@172.24.0.2:27017,172.24.0.3:27017,172.24.0.4:27017/?replicaSet=rsCold&authSource=admin'}
NS=tsecread
PASS=0; FAIL=0; declare -a FAILED
chk() {
  if [ "$2" = "$3" ]; then PASS=$((PASS+1)); printf '  PASS  %-52s %s\n' "$1" "$3"
  else FAIL=$((FAIL+1)); FAILED+=("$1"); printf '  FAIL  %-52s got=%s want=%s\n' "$1" "$3" "$2"; fi
}
H() { mongosh "$HOT" --quiet --eval "$1" 2>&1 | tail -1; }
C() { mongosh "$COLD" --quiet --eval "$1" 2>&1 | tail -1; }
R() { mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet --eval "$1" 2>&1 | tail -1; }
# One member by itself, for fsyncLock and its undo.
M() { mongosh "mongodb://dba:secret@$1/?authSource=admin&directConnection=true" --quiet --eval "$2" 2>&1 | tail -1; }
counter() { curl -s "http://127.0.0.1:$PDASH/api/snapshot" | python3 -c "import json,sys; print(json.load(sys.stdin)['counters'].get('$1',0))" 2>/dev/null || echo 0; }

HELD=""
unhold() {
  # Never leave a member of the shared archive unable to apply writes.
  # Until mongod says it is not locked. currentOp has no fsyncLock field on
  # 8.0, and a loop that asked it never unlocked: node0 stopped applying the
  # archive's oplog for 52 minutes on 2026-12-09 and held every majority index
  # build of the suites behind it.
  [ -n "$HELD" ] && M "$HELD" 'for (let i = 0; i < 10; i++) {
      let r; try { r = db.fsyncUnlock() } catch (e) { break }
      if (!r || r.ok !== 1 || Number(r.lockCount) === 0) break
    } print("unlocked")' >/dev/null
  HELD=""
}
cleanup() { unhold; pkill -9 -f "cline feeder --config $WDIR/" 2>/dev/null; pkill -9 -f "cline router --config $WDIR/" 2>/dev/null; }
trap cleanup EXIT

stopDaemons() {
  pkill -f "cline feeder --config $WDIR/|cline router --config $WDIR/" 2>/dev/null
  for _ in $(seq 1 30); do pgrep -f "cline feeder --config $WDIR/|cline router --config $WDIR/" >/dev/null 2>&1 || return 0; sleep 0.5; done
}
startFeeder() {
  cline feeder --config $CFG --log-file $LOGDIR/secread_f.log &
  for _ in $(seq 1 60); do
    [ "$(C 'print(!!db.getSiblingDB(process.env.TC_META).checkpoints.findOne({_id:"test"}))')" = "true" ] && return 0
    sleep 0.5
  done
  echo "  WARN  the feeder never wrote a checkpoint"
}
startRouter() {
  cline router --config $CFG --log-file $LOGDIR/secread_r.log &
  for _ in $(seq 1 30); do
    mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
      --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "  FATAL  the router never came up on $PORT"; exit 2
}

echo "== setup =="
grep -q 'archive_reads_from: secondary' $CFG || { echo "  FATAL  $CFG does not set router.archive_reads_from: secondary"; exit 2; }
stopDaemons
C "db.getSiblingDB(process.env.TC_META).checkpoints.deleteOne({_id:'test'});
   db.getSiblingDB(process.env.TC_META).watermarks.deleteMany({});
   db.getSiblingDB(process.env.TC_META).residency.deleteMany({});
   db.getSiblingDB(process.env.TC_META).markers.deleteMany({})" >/dev/null
startFeeder
startRouter
H "db.getSiblingDB(process.env.TC_DB).$NS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$NS.drop()" >/dev/null
# The collection exists on the fast tier, as it does for any collection the
# application has used: one it does not hold at all is answered as missing.
H "db.getSiblingDB(process.env.TC_DB).createCollection('$NS')" >/dev/null
# Twenty in the archive only, which is what eviction leaves, written with a
# majority so both secondaries hold them before one is held.
C "db.getSiblingDB(process.env.TC_DB).$NS.insertMany(Array.from({length:20},(_,i)=>({_id:i+1,n:i+1})), {writeConcern:{w:'majority'}})" >/dev/null
cline watermark --config $CFG --ns $DB.$NS --complete-from 2030-01-01T00:00:00Z >/dev/null 2>&1
sleep 1
chk "the archive holds twenty"                         "20" "$(C "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({}))")"
chk "the fast tier holds none"                         "0"  "$(H "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({}))")"

echo "== a point read goes to a secondary =="
before=$(counter archive_secondary_reads)
chk "an archived document is found"                    "20" "$(R "const d=db.getSiblingDB(process.env.TC_DB).$NS.findOne({_id:20}); print(d?d.n:'MISSING')")"
after=$(counter archive_secondary_reads)
chk "and a secondary answered it"                      "true" "$([ "$after" -gt "$before" ] && echo true || echo false)"

echo "== a secondary that has not applied a delete =="
SECS=$(C 'print(rs.status().members.filter(m=>m.stateStr==="SECONDARY").map(m=>m.name).join(" "))')
HELD=${SECS%% *}
chk "a secondary is held still"                        "true" "$(M "$HELD" 'print(db.fsyncLock().ok===1)')"
# Through the router, so each delete reaches the fast tier's oplog and is
# mirrored as a tombstone on the primary and the member not held.
for i in $(seq 1 8); do
  R "db.getSiblingDB(process.env.TC_DB).$NS.deleteOne({_id:$i})" >/dev/null
done
for _ in $(seq 1 60); do
  [ "$(C "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({_id:{\$lte:8}, _tcDeletedAt:{\$exists:true}}))")" = "8" ] && break
  sleep 0.5
done
chk "the primary holds eight tombstones"               "8" "$(C "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({_id:{\$lte:8}, _tcDeletedAt:{\$exists:true}}))")"
chk "the held secondary does not"                      "0" "$(M "$HELD" "db.getMongo().setReadPref('secondary'); print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({_id:{\$lte:8}, _tcDeletedAt:{\$exists:true}}))")"
# Past the deletes, so the point reads no longer find them in the fast tier's
# oplog window and rest on the archive's copy.
sleep 3
fb=$(counter archive_secondary_fallbacks)
got=$(R "const c=db.getSiblingDB(process.env.TC_DB).$NS; let live=[]; for (let i=1;i<=8;i++) { if (c.findOne({_id:i})) live.push(i) } print(live.length ? live.join(',') : 'none')")
chk "no deleted document comes back"                   "none" "$got"
fb2=$(counter archive_secondary_fallbacks)
chk "reads the held member could not answer went to the primary" "true" "$([ "$fb2" -gt "$fb" ] && echo true || echo false)"
unhold

echo "== and once it has caught up =="
chk "an archived document is found again"              "17" "$(R "const d=db.getSiblingDB(process.env.TC_DB).$NS.findOne({_id:17}); print(d?d.n:'MISSING')")"

echo
echo "================================"
echo "PASS $PASS   FAIL $FAIL"
if [ $FAIL -gt 0 ]; then echo "failed: ${FAILED[*]}"; exit $FAIL; fi
