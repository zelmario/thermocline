#!/bin/bash
# The _id line: updates of old documents by _id, copied up first.
#
# A collection whose _ids grow keeps its newest documents on the fast tier and
# its oldest in the archive. The router learns, from recent point reads, the
# _id below which they miss (internal/router/pointline.go), and an update by
# _id below it has its document copied up before the statement is sent, so it
# runs once instead of missing and running again (copyupahead.go).
#
# That is only an earlier version of what a miss already does. So this checks
# two things: the router took the early path (its counters moved), and every
# answer is the one a single cluster gives: the archived document read back
# whole, an $inc applied exactly once, an upsert and a delete untouched.
WDIR=${WDIR:-/root}
LOGDIR=${LOGDIR:-/var/log/cline}
PORT=${PORT:-27100}
DB=${DB:-shop}
DB2=${DB2:-wh}
META=${META:-_thermocline}
export TC_DB=$DB TC_DB2=$DB2 TC_META=$META
PDASH=$((PORT+10))
CFG=${CFG:-$WDIR/cline.yaml}
HOT=${HOT:-'mongodb://dba:secret@172.24.0.6:27017,172.24.0.7:27017,172.24.0.5:27017/?replicaSet=rsHot&authSource=admin'}
COLD=${COLD:-'mongodb://dba:secret@172.24.0.4:27017,172.24.0.2:27017,172.24.0.3:27017/?replicaSet=rsCold&authSource=admin'}
PASS=0; FAIL=0; declare -a FAILED
chk() {
  if [ "$2" = "$3" ]; then PASS=$((PASS+1)); printf '  PASS  %-58s %s\n' "$1" "$3"
  else FAIL=$((FAIL+1)); FAILED+=("$1"); printf '  FAIL  %-58s got=%s want=%s\n' "$1" "$3" "$2"; fi
}
R() { mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet --eval "$1" 2>&1 | tail -1; }
H() { mongosh "$HOT" --quiet --eval "$1" 2>&1 | tail -1; }
C() { mongosh "$COLD" --quiet --eval "$1" 2>&1 | tail -1; }
counter() { curl -s "http://127.0.0.1:$PDASH/api/snapshot" | grep -o "\"$1\"[: ]*[0-9]*" | grep -o '[0-9]*$'; }
NS=tline

stopDaemons() {
  pkill -f "cline feeder --config $WDIR/|cline router --config $WDIR/" 2>/dev/null
  for _ in $(seq 1 30); do pgrep -f "cline feeder --config $WDIR/|cline router --config $WDIR/" >/dev/null 2>&1 || return 0; sleep 0.5; done
}
startFeeder() {
  cline feeder --config $CFG --log-file $LOGDIR/line_f.log & FP=$!
  for _ in $(seq 1 60); do
    [ "$(C 'print(!!db.getSiblingDB(process.env.TC_META).checkpoints.findOne({_id:"test"}))')" = "true" ] && return 0
    sleep 0.5
  done
  echo "  WARN  the feeder never wrote a checkpoint"
}
startRouter() {
  cline router --config $CFG --log-file $LOGDIR/line_r.log & RP=$!
  for _ in $(seq 1 30); do
    mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
      --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "  FATAL  the router never came up on $PORT"; exit 2
}

echo "== setup =="
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$NS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$NS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_META).checkpoints.deleteOne({_id:'test'}); db.getSiblingDB(process.env.TC_META).watermarks.deleteMany({}); db.getSiblingDB(process.env.TC_META).residency.deleteMany({}); db.getSiblingDB(process.env.TC_META).evicting.deleteMany({})" >/dev/null
startFeeder
startRouter
# 1 to 600 archived: in the archive only, which is what an evicted document
# looks like. 10001 to 10600 recent: written through the router, so the fast
# tier holds them and the feeder mirrors them.
C "const c = db.getSiblingDB(process.env.TC_DB).$NS; const d = []; for (let i = 1; i <= 600; i++) d.push({_id: i, n: 0, tag: 'old' + i}); c.insertMany(d)" >/dev/null
R "const c = db.getSiblingDB(process.env.TC_DB).$NS; const d = []; for (let i = 10001; i <= 10600; i++) d.push({_id: i, n: 0, tag: 'new' + i}); c.insertMany(d)" >/dev/null
chk "the fast tier holds the recent 600 and none of the old" "600" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({}))")"

echo "== the line is learned from point reads =="
# 1,200 reads by _id, half of them old, which the line is learned from. Every
# one is read back whole.
LEARN=$(R "
  const c = db.getSiblingDB(process.env.TC_DB).$NS;
  let bad = 0;
  for (let i = 1; i <= 600; i++) {
    const o = c.findOne({_id: i}); if (!o || o.tag !== 'old' + i) bad++;
    const n = c.findOne({_id: 10000 + i}); if (!n || n.tag !== 'new' + (10000 + i)) bad++;
  }
  print(bad)")
chk "1,200 reads by _id all came back whole"              "0" "$LEARN"
OLD=$(R "
  const c = db.getSiblingDB(process.env.TC_DB).$NS;
  let bad = 0;
  for (let i = 1; i <= 100; i++) { const o = c.findOne({_id: i}); if (!o || o.tag !== 'old' + i) bad++; }
  print(bad)")
chk "100 more reads of old documents came back whole"     "0" "$OLD"
chk "a read of an _id nobody holds, below the line, finds nothing" "null" \
    "$(R "print(JSON.stringify(db.getSiblingDB(process.env.TC_DB).$NS.findOne({_id: 0.5})))")"

echo "== updates below the line are copied up first =="
A0=$(counter copied_up_ahead); A0=${A0:-0}
M0=$(counter write_misses); M0=${M0:-0}
UPD=$(R "
  const c = db.getSiblingDB(process.env.TC_DB).$NS;
  let m = 0, mod = 0;
  for (let i = 101; i <= 150; i++) { const r = c.updateOne({_id: i}, {\$inc: {n: 1}}); m += r.matchedCount; mod += r.modifiedCount; }
  print(m + '/' + mod)")
chk "50 updates of archived documents each matched and modified one" "50/50" "$UPD"
A1=$(counter copied_up_ahead); A1=${A1:-0}
M1=$(counter write_misses); M1=${M1:-0}
chk "they were copied up ahead"                           "true" "$([ $((A1 - A0)) -ge 40 ] && echo true || echo "false ($((A1 - A0)))")"
chk "and so did not miss on the fast tier first"          "true" "$([ $((M1 - M0)) -le 10 ] && echo true || echo "false ($((M1 - M0)))")"
chk "each \$inc was applied exactly once"                 "50" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({_id: {\$gte: 101, \$lte: 150}, n: 1}))")"
chk "the fast tier holds them now"                        "50" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({_id: {\$gte: 101, \$lte: 150}, n: 1}))")"
for _ in $(seq 1 20); do
  [ "$(C "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({_id: {\$gte: 101, \$lte: 150}, n: 1}))")" = 50 ] && break
  sleep 0.5
done
chk "and the archive has them as updated"                 "50" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({_id: {\$gte: 101, \$lte: 150}, n: 1}))")"

echo "== what the line does not take =="
# A connection that never authenticated: mongod refuses its update, and the
# router must not have moved the document with its own credentials first.
U0=$(counter copied_up_ahead); U0=${U0:-0}
UNAUTH=$(mongosh --port $PORT --quiet --eval "
  try { db.getSiblingDB(process.env.TC_DB).$NS.updateOne({_id: 160}, {\$inc: {n: 1}}); print('UPDATED') } catch (e) { print(e.code) }" 2>&1 | tail -1)
chk "an update from an unauthenticated connection is refused" "13" "$UNAUTH"
U1=$(counter copied_up_ahead); U1=${U1:-0}
chk "  and nothing was copied up ahead for it"            "0" "$((U1 - U0))"
R "db.getSiblingDB(process.env.TC_DB).$NS.updateOne({_id: 161}, {\$inc: {n: 1}})" >/dev/null
U2=$(counter copied_up_ahead); U2=${U2:-0}
chk "  while the same update authenticated was"           "1" "$((U2 - U1))"
R0=$(counter copied_up_ahead); R0=${R0:-0}
chk "updates of recent documents match on the fast tier"  "50" \
    "$(R "const c = db.getSiblingDB(process.env.TC_DB).$NS; let m = 0; for (let i = 10001; i <= 10050; i++) m += c.updateOne({_id: i}, {\$inc: {n: 1}}).matchedCount; print(m)")"
R1=$(counter copied_up_ahead); R1=${R1:-0}
chk "and none of them was copied up ahead"                "true" "$([ $((R1 - R0)) -le 2 ] && echo true || echo "false ($((R1 - R0)))")"
chk "an update of a copied-up document matches it once more" "1/2" \
    "$(R "const c = db.getSiblingDB(process.env.TC_DB).$NS; const r = c.updateOne({_id: 101}, {\$inc: {n: 1}}); print(r.matchedCount + '/' + c.findOne({_id: 101}).n)")"
chk "an update below the line of an _id nobody holds matches nothing" "0" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$NS.updateOne({_id: 0.25}, {\$set: {x: 1}}).matchedCount)")"
chk "and creates nothing"                                 "0" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({_id: 0.25}))")"
chk "an upsert of an archived _id updates it, not a new one" "1/0/1" \
    "$(R "const c = db.getSiblingDB(process.env.TC_DB).$NS; const r = c.updateOne({_id: 200}, {\$inc: {n: 1}}, {upsert: true}); const d = c.findOne({_id: 200}); print(r.matchedCount + '/' + r.upsertedCount + '/' + d.n + (d.tag === 'old200' ? '' : ' tag ' + d.tag))")"
chk "a filter of more than the _id is resolved the old way" "1" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$NS.updateOne({_id: 300, tag: 'old300'}, {\$set: {n: 5}}).matchedCount)")"
chk "an updateOne whose filter the document fails matches nothing" "0" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$NS.updateOne({_id: 301, tag: 'nope'}, {\$set: {n: 5}}).matchedCount)")"
chk "a delete of an archived _id still deletes it"        "1" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$NS.deleteOne({_id: 400}).deletedCount)")"
chk "and it stays gone"                                   "null" \
    "$(R "print(JSON.stringify(db.getSiblingDB(process.env.TC_DB).$NS.findOne({_id: 400})))")"
chk "an update inside a transaction matches the archived document" "1/1" \
    "$(R "
      const s = db.getMongo().startSession(); const c = s.getDatabase(process.env.TC_DB).$NS;
      let m = -1;
      for (let a = 0; a < 5; a++) {
        try { s.startTransaction(); m = c.updateOne({_id: 500}, {\$inc: {n: 1}}).matchedCount; s.commitTransaction(); break; }
        catch (e) { try { s.abortTransaction(); } catch (_) {} }
      }
      print(m + '/' + db.getSiblingDB(process.env.TC_DB).$NS.findOne({_id: 500}).n)")"

stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$NS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$NS.drop()" >/dev/null
echo
echo "================================"
echo "PASS $PASS   FAIL $FAIL"
[ $FAIL -gt 0 ] && printf 'failed: %s\n' "${FAILED[*]}"
exit $FAIL
