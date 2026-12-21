#!/bin/bash
# What happens when the two tiers have different indexes, which they always do.
#
# Nothing copies indexes between the tiers, in either direction, and that is
# deliberate: the fast tier carries the application's query plans, and the
# rollout guide tells operators to drop most of the cheap tier's indexes to
# reclaim its storage. So the archive is expected to be able to *find* any
# document and not expected to be able to answer any query efficiently.
#
# The line that matters is between slow and broken. A fallback read that scans
# is fine. A fallback read that errors is an application that worked before
# adoption and does not after, which is the promise this whole system makes.
# Parallel-safe knobs. Every default reproduces the single-worker layout, so a
# suite run by hand behaves exactly as it always has. psweep.sh sets them per
# worker: its own databases, its own bookkeeping database, its own port block,
# and its own directory for configs and logs. That directory is also what scopes
# the pkills below to this worker's daemons, because every one of them carries
# --config $WDIR/... on its command line.
WDIR=${WDIR:-/root}
LOGDIR=${LOGDIR:-/var/log/cline}
PORT=${PORT:-27100}
DB=${DB:-shop}
DB2=${DB2:-wh}
META=${META:-_thermocline}
# mongosh is node, so the suites reach these through process.env rather than
# shell expansion. Half the eval strings are single-quoted at the shell, where a
# $VAR would not expand and would silently query the wrong database.
export TC_DB=$DB TC_DB2=$DB2 TC_META=$META
P1=$((PORT+1)); P2=$((PORT+2)); P3=$((PORT+3)); PDASH=$((PORT+10)); PALT=$((PORT+17))
CFG=${CFG:-$WDIR/cline.yaml}
HOT=${HOT:-'mongodb://dba:secret@172.24.0.6:27017,172.24.0.7:27017,172.24.0.5:27017/?replicaSet=rsHot&authSource=admin'}
COLD=${COLD:-'mongodb://dba:secret@172.24.0.4:27017,172.24.0.2:27017,172.24.0.3:27017/?replicaSet=rsCold&authSource=admin'}
NS=tidx
ANS=tidxadopt
ONS=tidxopt
N=${N:-40000}
PASS=0; FAIL=0; declare -a FAILED
chk() {
  if [ "$2" = "$3" ]; then PASS=$((PASS+1)); printf '  PASS  %-52s %s\n' "$1" "$3"
  else FAIL=$((FAIL+1)); FAILED+=("$1"); printf '  FAIL  %-52s got=%s want=%s\n' "$1" "$3" "$2"; fi
}
R() { mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet --eval "$1" 2>&1 | tail -1; }

# routerUp is the same ping R makes, without the pipe, and it exists because a
# wait loop has to test the command's own status.
#
# R ends in `| tail -1`, so a pipeline's status is tail's and is zero however
# badly mongosh failed. Every `do R 'ping' && break` loop in this file therefore
# broke on its first iteration and waited for nothing at all: the router was
# given no time to come up, and whatever ran next met a closed port. On an idle
# box the router wins that race and nothing shows; under a parallel sweep it
# does not, and the result is a write failing into /dev/null and a later check
# reporting something else entirely. Measured: testindexes reported "carol
# reached the archive got=2 want=3" for a router that was still starting.
routerUp() { mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
  --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1; }
H() { mongosh "$HOT" --quiet --eval "$1" 2>&1 | tail -1; }
C() { mongosh "$COLD" --quiet --eval "$1" 2>&1 | tail -1; }

stopDaemons() {
  pkill -f "cline feeder --config $WDIR/|cline router --config $WDIR/" 2>/dev/null
  for _ in $(seq 1 30); do pgrep -f "cline feeder --config $WDIR/|cline router --config $WDIR/" >/dev/null 2>&1 || return 0; sleep 0.5; done
}
startFeeder() {
  cline feeder --config $CFG --log-file $LOGDIR/idx_f.log & FP=$!
  for _ in $(seq 1 60); do
    [ "$(C 'print(!!db.getSiblingDB(process.env.TC_META).checkpoints.findOne({_id:"test"}))')" = "true" ] && return 0
    sleep 0.5
  done
  echo "  WARN  the feeder never wrote a checkpoint"
}
startRouter() {
  cline router --config $CFG --log-file $LOGDIR/idx_r.log & RP=$!
  for _ in $(seq 1 30); do
    mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
      --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "  FATAL  the router never came up on $PORT"; exit 2
}

# PART=n runs the setup and then only part n of this suite, so a sweep can run
# its parts on separate workers at once; unset, the whole suite runs as always.
# psweep.sh names a part as suite@n. A helper a later part calls is defined
# above the setup, not in the part that first needs it.
inpart() { [ -z "${PART:-}" ] || [ "$PART" = "$1" ]; }

echo "== setup: $N documents with a kilobyte each =="
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$NS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$NS.drop(); db.getSiblingDB(process.env.TC_META).checkpoints.deleteOne({_id:'test'}); db.getSiblingDB(process.env.TC_META).watermarks.deleteMany({}); db.getSiblingDB(process.env.TC_META).residency.deleteMany({})" >/dev/null
startFeeder
startRouter

# A kilobyte of padding each, so a blocking sort over the collection is well
# past the 32 MB in-memory sort limit. That limit is the thing being probed:
# with an index the sort is free, without one it has to be spilled or refused.
H "const c=db.getSiblingDB(process.env.TC_DB).$NS; const pad='x'.repeat(1024);
   for (let b=0; b<$N/2000; b++) {
     const d=[];
     for (let i=0;i<2000;i++){ const n=b*2000+i; d.push({_id:n, sortme:($N-n), grp:'g'+(n%10), body:pad}); }
     c.insertMany(d);
   }" >/dev/null
for _ in $(seq 1 300); do
  [ "$(C "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({_tcDeletedAt:{\$exists:false}}))")" = "$N" ] && break
  sleep 1
done
echo "  archive holds $(C "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({}))")"

if inpart 1; then
echo "== indexes are not copied, in either direction =="
# Stated as a check rather than a comment, because somebody will eventually
# assume otherwise and this says so out loud.
H "db.getSiblingDB(process.env.TC_DB).$NS.createIndex({sortme:1},{name:'fast_sortme'})" >/dev/null
R "db.getSiblingDB(process.env.TC_DB).$NS.createIndex({grp:1},{name:'via_router_grp'})" >/dev/null
sleep 4
chk "the fast tier has the index"               "true"  "$(H "print(db.getSiblingDB(process.env.TC_DB).$NS.getIndexes().some(i=>i.name=='fast_sortme'))")"
chk "the archive did not get it"                "false" "$(C "print(db.getSiblingDB(process.env.TC_DB).$NS.getIndexes().some(i=>i.name=='fast_sortme'))")"
chk "nor one created through the router"        "false" "$(C "print(db.getSiblingDB(process.env.TC_DB).$NS.getIndexes().some(i=>i.name=='via_router_grp'))")"

echo "== every read below falls through to the archive =="
cline watermark --config $CFG --ns $DB.$NS --complete-from 2030-01-01T00:00:00Z >/dev/null
sleep 7
chk "an unsorted fallback read is answered"     "$N" "$(R "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({}))")"

echo "== a sort the archive has no index for =="
# PSMDB 8.0 ships allowDiskUseByDefault true and a 100 MB sort limit, so the
# easy case passes for free and proves nothing. These reads are run against a
# deliberately tightened archive: a 1 MB sort limit, which $N kilobyte
# documents cannot possibly fit inside. That is also a real configuration,
# since operators lower these to protect a cluster from expensive queries.
C 'db.adminCommand({setParameter:1, internalQueryMaxBlockingSortMemoryUsageBytes: 1048576})' >/dev/null
# This is the one that matters. The fast tier answers it from an index. The
# archive has to sort $N kilobyte documents with nothing to help it, which is
# far past the 32 MB in-memory limit, so it either spills to disk or fails. A
# query that worked before adoption must not start failing after it.
SORTED=$(R "
  try {
    const c=db.getSiblingDB(process.env.TC_DB).$NS.find({}).sort({sortme:1}).limit(3).toArray();
    print(c.length===3 ? c[0].sortme : 'SHORT:'+c.length);
  } catch(e) { print('ERR '+e.message.substring(0,70)); }")
chk "a sorted fallback read is answered"        "1" "$SORTED"
# And the whole thing, not just the first page, since a limit lets the server
# use a top-k sort that fits in memory whatever the collection size.
BIGSORT=$(R "
  try { print(db.getSiblingDB(process.env.TC_DB).$NS.find({}).sort({sortme:1}).itcount()); }
  catch(e) { print('ERR '+e.message.substring(0,70)); }")
chk "a full sorted scan is answered"            "$N" "$BIGSORT"

echo "== the same, with the archive refusing to spill =="
# The configuration where this genuinely breaks: no disk use, and a limit the
# sort cannot fit in. If the router does not ask for disk use itself, a query
# the fast tier answers from an index becomes an error on the archive.
C 'db.adminCommand({setParameter:1, allowDiskUseByDefault: false})' >/dev/null
NODISK=$(R "
  try { print(db.getSiblingDB(process.env.TC_DB).$NS.find({}).sort({sortme:1}).itcount()); }
  catch(e) { print('ERR '+e.message.substring(0,60)); }")
chk "a sorted read works even with spilling off" "$N" "$NODISK"
C 'db.adminCommand({setParameter:1, allowDiskUseByDefault: true})' >/dev/null

echo "== an aggregation sort, which has its own rules =="
AGGSORT=$(R "
  try { print(db.getSiblingDB(process.env.TC_DB).$NS.aggregate([{\$sort:{sortme:1}},{\$limit:1}]).toArray()[0].sortme); }
  catch(e) { print('ERR '+e.message.substring(0,70)); }")
chk "a sorted aggregation is answered"          "1" "$AGGSORT"

echo "== a big answer from the archive is split into batches =="
# readBatch counted documents and not bytes, so a client asking for a large
# batch of large documents had the router assemble one reply of arbitrary size:
# past the wire protocol's limit, and large enough to take the proxy down and
# every connection on it. mongod bounds a batch by bytes; so must this.
#
# 40,000 kilobyte documents is forty megabytes, and asking for all of them in
# one batch is what a driver does when told batchSize.
BIG=$(R "
  try {
    const c = db.getSiblingDB(process.env.TC_DB).$NS.find({}).batchSize(40000);
    let n = 0;
    while (c.hasNext() && n < $N) { c.next(); n++; }
    print(n);
  } catch(e) { print('ERR '+e.message.substring(0,70)); }")
chk "every document arrives across batches"      "$N" "$BIG"

echo "== a query whose index exists only on the fast tier =="
chk "a filter on an archive-unindexed field works" "4000" "$(R "print(db.getSiblingDB(process.env.TC_DB).$NS.countDocuments({grp:'g3'}))")"

# Put the archive back the way it was found.
C 'db.adminCommand({setParameter:1, internalQueryMaxBlockingSortMemoryUsageBytes: 104857600})' >/dev/null
C 'db.adminCommand({setParameter:1, allowDiskUseByDefault: true})' >/dev/null

echo "== what cline indexes reports, and what it refuses to suggest =="
# The report is what an operator decides from, and --commands is what they will
# paste into an archive, so both are checked against a collection whose indexes
# are known rather than against prose.
#
# Two of the fast tier's index options must never cross. A unique index on the
# archive can refuse a write the feeder has to make, because a value deleted and
# written again collides with the tombstoned copy of the old one. A TTL index
# would delete the copies the archive exists to keep, and nothing would report
# it: the documents would simply stop being there.
IXNS=tidxrep
H "db.getSiblingDB(process.env.TC_DB).$IXNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$IXNS.drop()" >/dev/null
H "const c=db.getSiblingDB(process.env.TC_DB).$IXNS;
   c.insertOne({_id:1, customer:1, createdAt:new Date(), email:'a@x', nested:{path:1}});
   c.createIndex({customer:1, createdAt:-1});
   c.createIndex({email:1},{unique:true});
   c.createIndex({createdAt:1},{expireAfterSeconds:3600, name:'ttl_idx'});
   c.createIndex({'nested.path':1});" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$IXNS.insertOne({_id:1})" >/dev/null

REP=$(cline indexes --config $CFG --ns $DB.$IXNS 2>&1)
chk "the report names an index the archive lacks" "true" \
    "$(grep -q 'customer_1_createdAt_-1' <<<"$REP" && echo true || echo false)"
chk "and warns about the TTL one by name"        "true" \
    "$(grep -qE 'ttl_idx.*would delete' <<<"$REP" && echo true || echo false)"

CMDS=$(cline indexes --config $CFG --ns $DB.$IXNS --commands 2>&1 | grep 'createIndex(')
chk "--commands offers the missing ones"          "3" "$(grep -c 'createIndex(' <<<"$CMDS" || true)"
chk "and never the TTL one"                       "0" "$(grep -c 'ttl_idx' <<<"$CMDS" || true)"
chk "and never carries unique across"             "0" "$(grep -c 'unique' <<<"$CMDS" || true)"
# A nested path has a dot in its field name, so an unquoted key is not valid
# JavaScript and the whole block would fail to run.
chk "a nested path is quoted"                     "true" \
    "$(grep -q '"nested.path"' <<<"$CMDS" && echo true || echo false)"

# The strongest check: the output is not merely plausible, it runs.
#
# Through --eval rather than piped on stdin. Same URI, different topology:
# mongosh given a script on stdin connects direct to whichever member it lands
# on, so every createIndex is refused with NotWritablePrimary, while --eval on
# the identical URI discovers the replica set and reaches the primary. This
# passed for as long as it landed on the primary and started failing the moment
# an election moved it, which is the shape of check that hides for weeks.
mongosh "$COLD" --quiet --eval "$CMDS" >/dev/null 2>&1
chk "the commands run against the archive"        "4" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$IXNS.getIndexes().length)")"
chk "and none of them arrived unique or expiring" "true" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$IXNS.getIndexes().every(i=>!i.unique && i.expireAfterSeconds===undefined))")"
AFTER=$(cline indexes --config $CFG --ns $DB.$IXNS 2>&1)
chk "the report then shows only the TTL one left" "true" \
    "$(grep -qE 'ttl_idx' <<<"$AFTER" && ! grep -q 'customer_1_createdAt_-1' <<<"$AFTER" && echo true || echo false)"
H "db.getSiblingDB(process.env.TC_DB).$IXNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$IXNS.drop()" >/dev/null

echo "== a TTL index on the archive, which is the archive deleting history =="
# The one finding here that is not about speed. Every other line this suite
# checks is a read being slower than it could be; a TTL index on the archive is
# documents leaving the only tier that was keeping them, on a schedule nothing
# here set. On an adoption it arrives with the cluster, and it is invisible from
# the fast tier: a read the fast tier answers whole never asks the archive, and a
# read that falls through comes back short with no error on it.
#
# Nothing reported it, which is what these checks are about. Both the report an
# operator runs before adopting and the daemons that read the archive's indexes
# have to say it.
XNS=tidxrep
H "db.getSiblingDB(process.env.TC_DB).$XNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$XNS.drop()" >/dev/null
C "const c=db.getSiblingDB(process.env.TC_DB).$XNS;
   c.insertOne({_id:1, createdAt:new Date()});
   c.createIndex({createdAt:1},{expireAfterSeconds:2592000, name:'arch_ttl'});" >/dev/null
XREP=$(cline indexes --config $CFG --ns $DB.$XNS 2>&1)
chk "the report says the archive expires this one" "true" \
    "$(grep -q 'the ARCHIVE expires documents of this collection' <<<"$XREP" && echo true || echo false)"
chk "and names the index and the interval"        "true" \
    "$(grep -qE 'arch_ttl.*720h' <<<"$XREP" && echo true || echo false)"
chk "and says the fall-through answer is short"   "true" \
    "$(grep -q 'short by whatever expired' <<<"$XREP" && echo true || echo false)"
chk "--commands offers the drop, not a create"    "1" \
    "$(cline indexes --config $CFG --ns $DB.$XNS --commands 2>&1 | grep -c "dropIndex(\"arch_ttl\")" || true)"
# Two tiers whose indexes agree perfectly can still be losing history, so the
# finding must not be hidden behind "every index the fast tier has, the archive
# has too".
H "const c=db.getSiblingDB(process.env.TC_DB).$XNS;
   c.insertOne({_id:2, createdAt:new Date()});" >/dev/null
chk "and it is reported even when nothing is missing" "true" \
    "$(cline indexes --config $CFG --ns $DB.$XNS 2>&1 | grep -q 'expiring documents of tiered collections' && echo true || echo false)"

# And the daemons say it themselves, because an operator who never runs the
# report should still find it in a log. The router asks the indexer for every
# namespace it manages at startup, which is where the archive's indexes are read.
stopDaemons
rm -f $LOGDIR/idx_r.log
startRouter
# The indexer runs in the background behind the router's port, so the warning can
# land a moment after it answers a ping.
for _ in $(seq 1 40); do
  grep -q 'the archive expires documents of a tiered collection' $LOGDIR/idx_r.log && break
  sleep 0.5
done
chk "the router warns about it once per namespace" "1" \
    "$(grep -c 'the archive expires documents of a tiered collection' $LOGDIR/idx_r.log || true)"
chk "and the warning names the interval"          "true" \
    "$(grep -qE 'after=720h' $LOGDIR/idx_r.log && echo true || echo false)"
chk "and it says what the operator can do"        "true" \
    "$(grep -q 'drop it on the archive to keep that history' $LOGDIR/idx_r.log && echo true || echo false)"
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$XNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$XNS.drop()" >/dev/null
startFeeder
startRouter

echo "== the collection an adoption starts with, written to before it is read =="
# The shape every adoption has: the existing cluster becomes the archive
# carrying the application's indexes, the fast tier is new and empty, and the
# application is pointed at the router. This collection is tiered, nothing warms
# it, and no read of it ever falls through, so the only thing that ever creates
# it on the fast tier is the application's own first insert.
#
# The unique index is the point. The router reads the FAST TIER's unique indexes
# to know which values it has to protect across both tiers, so a fast tier that
# has never been given them means neither mongod nor the key registry is
# enforcing one. A constraint the application has relied on for years must not
# stop holding on the day it is adopted.
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$ANS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$ANS.drop()" >/dev/null
# The registry lives on the fast tier and outlives the collection, so a re-run
# would inherit its own last run's claims and refuse a value nothing holds any
# more. Adoption means nothing has been claimed yet, so say so.
H "db.getSiblingDB(process.env.TC_META).keys.deleteMany({ns:process.env.TC_DB+'.$ANS'})" >/dev/null
C "const c=db.getSiblingDB(process.env.TC_DB).$ANS;
   c.createIndex({code:1},{unique:true, name:'code_1'});
   c.createIndex({owner:1},{name:'owner_1'});
   c.insertMany([{_id:1,code:'A-001',owner:'ann'},{_id:2,code:'A-002',owner:'bo'}])" >/dev/null
chk "the archive carries it, the fast tier does not" "false" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().includes('$ANS'))")"
startFeeder
startRouter

chk "the fast tier is given the unique index"      "true" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$ANS.getIndexes().some(i=>i.name=='code_1' && i.unique===true))")"
# The documented adoption step, and it only works because of the line above.
# The registry protects what it knows about, and a database adopted with
# documents already in it starts with none of them claimed. RebuildKeys reads
# the constraint from the FAST TIER's unique indexes, so against a fast tier
# that had never been given them it walked both tiers and claimed nothing,
# reporting success. That is the check below: not that the command ran, but
# that it found a constraint to enforce.
REB=$(cline keys --config $CFG --rebuild 2>&1)
chk "keys --rebuild finds a constraint to enforce" "true" \
    "$(grep -qE "$ANS" <<<"$REB" && echo true || echo false)"
# Both halves of the constraint, because they fail for different reasons: a
# value the archive holds is the registry's job, and a value only this fast tier
# holds is mongod's.
chk "a code the archive already holds is refused"  "refused" \
    "$(R "try{db.getSiblingDB(process.env.TC_DB).$ANS.insertOne({_id:10,code:'A-001',owner:'cy'});print('ACCEPTED')}catch(e){print('refused')}")"
chk "and the same new code twice is refused"       "refused" \
    "$(R "const c=db.getSiblingDB(process.env.TC_DB).$ANS;
          try{c.insertOne({_id:11,code:'B-001',owner:'cy'})}catch(e){print('first insert refused: '+e.message.substring(0,40))}
          try{c.insertOne({_id:12,code:'B-001',owner:'di'});print('ACCEPTED')}catch(e){print('refused')}")"
chk "so the fast tier holds one B-001, not two"    "1" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$ANS.countDocuments({code:'B-001'}))")"
# The consequence of getting the above wrong, and the reason it is not merely
# slow: a document the fast tier accepted and the archive's unique index refuses
# cannot be mirrored, and the feeder that cannot mirror it stops mirroring
# everything behind it. This check is what says the archive is still moving.
sleep 6
chk "and mirroring is still running behind it"     "true" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$ANS.countDocuments({code:'B-001'})===1)")"
H "db.getSiblingDB(process.env.TC_DB).$ANS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$ANS.drop()" >/dev/null

echo "== an index the copy has to carry whole =="
# An index carries more than its keys, and the fast tier's copy is built from
# the archive's definition. A text index reports its key as {_fts, _ftsx} and
# keeps the meaning in weights; a wildcard index keeps it in wildcardProjection.
# Copied without them, one is refused by MongoDB and the other silently becomes
# an index over every field of every document.
#
# createIndexes is one command for the whole batch, so the refusal took the
# other indexes of the collection with it: measured, this collection ended up
# holding _id_ and nothing else, retried every minute, for ever. That is an
# adopted collection with a search box on it, and the only sign is a log line.
TXNS=tidxtext
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$TXNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$TXNS.drop()" >/dev/null
C "const c=db.getSiblingDB(process.env.TC_DB).$TXNS;
   c.insertMany([{_id:1,title:'red widget',body:'a plain widget',a:1,b:2},
                 {_id:2,title:'blue gadget',body:'red red red',a:3,b:4}]);
   c.createIndex({title:'text',body:'text'},{name:'txt',weights:{title:10,body:1}});
   c.createIndex({'\$**':1},{name:'wild',wildcardProjection:{a:1,b:1}});
   c.createIndex({a:1},{name:'plain_a'})" >/dev/null
chk "the archive carries all three"                "true" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$TXNS.getIndexes().length === 4)")"
startFeeder
startRouter
# A read of an archived document is what copies the collection up, and the
# indexer runs with it.
R "db.getSiblingDB(process.env.TC_DB).$TXNS.findOne({_id:1})" >/dev/null 2>&1
for _ in $(seq 1 30); do
  [ "$(H "print(db.getSiblingDB(process.env.TC_DB).$TXNS.getIndexes().length)")" -ge 4 ] && break
  sleep 1
done
IX() { H "print(JSON.stringify(db.getSiblingDB(process.env.TC_DB).$TXNS.getIndexes().filter(function (i) { return i.name === '$1' })[0] || null))"; }
# The ordinary index is the one that says the batch was not lost wholesale.
chk "the ordinary index arrived"                   "true" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$TXNS.getIndexes().some(function (i) { return i.name === 'plain_a' }))")"
chk "the text index arrived"                       "true" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$TXNS.getIndexes().some(function (i) { return i.name === 'txt' }))")"
chk "and kept the weights that rank a search"      "10" \
    "$(H "const i = db.getSiblingDB(process.env.TC_DB).$TXNS.getIndexes().filter(function (x) { return x.name === 'txt' })[0]; print(i && i.weights ? i.weights.title : 'missing')")"
chk "the wildcard index kept its projection"       "true" \
    "$(H "const i = db.getSiblingDB(process.env.TC_DB).$TXNS.getIndexes().filter(function (x) { return x.name === 'wild' })[0]; print(!!(i && i.wildcardProjection && i.wildcardProjection.a === 1))")"
# And the thing an index exists for: the same search, ranked the same way. With
# title weighted ten to one, the document whose title matches comes first, and a
# copy without the weights puts the other one there.
chk "the router ranks a text search as the archive does" "$(C "print(db.getSiblingDB(process.env.TC_DB).$TXNS.find({\$text:{\$search:'red'}},{score:{\$meta:'textScore'}}).sort({score:{\$meta:'textScore'}}).toArray().map(function (d) { return d._id }).join(','))")" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$TXNS.find({\$text:{\$search:'red'}},{score:{\$meta:'textScore'}}).sort({score:{\$meta:'textScore'}}).toArray().map(function (d) { return d._id }).join(','))")"
H "db.getSiblingDB(process.env.TC_DB).$TXNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$TXNS.drop()" >/dev/null

echo "== the options an adopted collection carries, which documents do not =="
# A collection is more than its documents, and the fast tier is filled with
# documents. In an adoption the existing cluster becomes the archive carrying
# its collections as they are, and the fast tier's copy is brought into
# existence by the first insert, which carries no options at all.
#
# Two of them decide answers rather than speed. Measured before this was fixed,
# on a collection created with {locale:'en',strength:2}: the application's own
# cluster answered countDocuments({name:'alice'}) with 2 and the router answered
# 1 as soon as the fast tier held the documents. And a write the archive's
# validator rejects was accepted. Neither said anything.
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$ONS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$ONS.drop()" >/dev/null
C "const d=db.getSiblingDB(process.env.TC_DB);
   d.createCollection('$ONS', {collation:{locale:'en',strength:2},
     validator:{\$jsonSchema:{bsonType:'object',required:['email'],
                properties:{email:{bsonType:'string'}}}}});
   d.$ONS.insertMany([{_id:1,name:'Alice',email:'a@x'},{_id:2,name:'alice',email:'b@x'},
                      {_id:3,name:'BOB',email:'c@x'}]);" >/dev/null
chk "the archive answers case-insensitively"      "2" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$ONS.countDocuments({name:'alice'}))")"
chk "and the fast tier has never held it"         "false" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().includes('$ONS'))")"
startFeeder
startRouter

chk "the fast tier's copy carries the collation"  "en" \
    "$(H "const c=db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'$ONS'})[0];
          print(c&&c.options&&c.options.collation?c.options.collation.locale:'none')")"
chk "and the validator"                           "true" \
    "$(H "const c=db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'$ONS'})[0];
          print(!!(c&&c.options&&c.options.validator))")"
# The behaviour, not the metadata. The documents have to be on the fast tier
# before it can be said to hold them: a point read by _id is what copies one up,
# which is what ordinary traffic does. Claiming completeness over an empty fast
# tier is a false claim, and the zero it then answers is correct rather than the
# bug this is looking for.
R "[1,2,3].forEach(i=>db.getSiblingDB(process.env.TC_DB).$ONS.findOne({_id:i}))" >/dev/null
for _ in $(seq 1 30); do
  [ "$(H "print(db.getSiblingDB(process.env.TC_DB).$ONS.countDocuments({}))")" = "3" ] && break
  sleep 0.5
done
chk "the fast tier holds them after the copy-up"  "3" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$ONS.countDocuments({}))")"
# With the fast tier answering, the same query the application has always run
# must give the same answer it has always given.
cline watermark --config $CFG --ns $DB.$ONS --complete-all >/dev/null 2>&1
sleep 7
chk "the router still answers case-insensitively" "2" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$ONS.countDocuments({name:'alice'}))")"
chk "and still refuses what the validator refuses" "refused" \
    "$(R "try{db.getSiblingDB(process.env.TC_DB).$ONS.insertOne({_id:9,email:12345});print('ACCEPTED')}catch(e){print('refused')}")"

echo "== the same, when a copy-up is what recreates the collection =="
# Everything above was carried by the router's startup pass, which runs once and
# sees every managed namespace as it was then. An application that drops the
# collection and keeps reading gets the fast tier's copy back from the first
# copy-up, and an insert carries no options at all. Measured before this: the
# collation carried at startup was gone from the recreated copy, and the query
# the application has always run answered 1 where its own cluster answers 2.
#
# **These three checks caught a second defect on 2026-09-08, in a sweep, and it
# would have been dismissed as a flake.** The reads below are sequential and the
# promotions they cause are not: a point read that misses answers from the
# archive and promotes in the background. A second promotion arriving while the
# first was still creating the collection used to give up waiting and insert, and
# an insert creates it bare. So all three failed together, once, on a loaded
# machine, and passed alone.
#
# It does not fail reliably, and that is worth knowing rather than fixing here:
# the window is however long one create takes, measured at one round in six under
# load and none in twelve on an idle box. If this section fails again, run it
# alone before believing it, and if it passes alone, look at what else was
# running rather than closing the tab. See EnsureCollection.
R "db.getSiblingDB(process.env.TC_DB).$ONS.drop()" >/dev/null
chk "the fast tier no longer holds it"            "false" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().includes('$ONS'))")"
chk "and the archive kept its documents"          "3" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$ONS.countDocuments({_tcDeletedAt:{\$exists:false}}))")"
R "[1,2,3].forEach(i=>db.getSiblingDB(process.env.TC_DB).$ONS.findOne({_id:i}))" >/dev/null
for _ in $(seq 1 30); do
  [ "$(H "print(db.getSiblingDB(process.env.TC_DB).$ONS.countDocuments({}))")" = "3" ] && break
  sleep 0.5
done
chk "the copy-up recreated it with the collation" "en" \
    "$(H "const c=db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'$ONS'})[0];
          print(c&&c.options&&c.options.collation?c.options.collation.locale:'none')")"
chk "and with the validator"                      "true" \
    "$(H "const c=db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'$ONS'})[0];
          print(!!(c&&c.options&&c.options.validator))")"
cline watermark --config $CFG --ns $DB.$ONS --complete-all >/dev/null 2>&1
sleep 7
chk "so the router still answers the same"        "2" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$ONS.countDocuments({name:'alice'}))")"

H "db.getSiblingDB(process.env.TC_DB).$ONS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$ONS.drop()" >/dev/null

echo "== and the other writes that create the collection =="
# A copy-up is not the only write that brings a namespace into existence on the
# fast tier. An insert, an upsert and a bulkWrite each do it too, and a collection
# created by a write carries none of the archive's options. Measured on a
# collection the archive holds with {locale:'en',strength:2}: the copy an insert
# created had none, so the archive answered countDocuments({name:'alice'}) with 3
# and the fast tier's copy with 0.
#
# The drop goes through the router each time, which is what tells the indexer to
# forget the namespace. A drop straight at the fast tier does not, and that is a
# limitation of its own.
#
# The archive's copy is made here, because the section above ends by dropping
# both tiers. Without this the archive has no collection to take options from and
# every check below reads "none" for a reason that has nothing to do with the
# write paths.
C "const d=db.getSiblingDB(process.env.TC_DB);
   d.createCollection('$ONS', {collation:{locale:'en',strength:2},
     validator:{\$jsonSchema:{bsonType:'object',required:['email'],
                properties:{email:{bsonType:'string'}}}}});
   d.$ONS.insertMany([{_id:1,name:'Alice',email:'a@x'},{_id:2,name:'alice',email:'b@x'}]);" >/dev/null
chk "the archive holds it with a collation again" "en" \
    "$(C "const c=db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'$ONS'})[0];
          print(c&&c.options&&c.options.collation?c.options.collation.locale:'none')")"
for path in insert upsert bulkWrite; do
  R "db.getSiblingDB(process.env.TC_DB).$ONS.drop()" >/dev/null
  case $path in
    insert)
      R "db.getSiblingDB(process.env.TC_DB).$ONS.insertOne({_id:50,name:'Carol',email:'c1@x'})" >/dev/null ;;
    upsert)
      R "db.getSiblingDB(process.env.TC_DB).$ONS.updateOne({_id:51},{\$set:{name:'Carol',email:'c2@x'}},{upsert:true})" >/dev/null ;;
    bulkWrite)
      R "db.getSiblingDB(process.env.TC_DB).$ONS.bulkWrite([{insertOne:{document:{_id:52,name:'Carol',email:'c3@x'}}}])" >/dev/null ;;
  esac
  chk "a $path creates it with the collation"     "en" \
      "$(H "const c=db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'$ONS'})[0];
            print(c&&c.options&&c.options.collation?c.options.collation.locale:'none')")"
done
R "db.getSiblingDB(process.env.TC_DB).$ONS.drop()" >/dev/null

echo "== the same options going the other way, into the archive =="
# Options travel upward on their own, because an adoption starts with the
# archive holding everything. Downward nothing carried them: a collection
# created through the router exists on the fast tier with its options, and the
# archive's copy is brought into existence by the feeder's first mirrored
# insert, which carries none.
#
# Measured before this: the fast tier answered countDocuments({name:'alice'})
# with 2 and the archive with 1, so every read that fell through, which is every
# read of an evicted document, matched differently from the tier the application
# had been talking to.
# additionalProperties false on purpose: it is the shape that refuses a
# tombstone, which is the document with a mark added, and the archive did not
# have a validator to refuse one with until this carried it down.
#
# The feeder's log is appended to, never truncated, so the check below counts
# what this section caused rather than how many lines the file holds: measured,
# a refusal logged on 2026-08-22 by a run of another suite failed this check on
# 2026-09-05, on a binary that refused nothing. Same shape as the baseline
# testkeys.sh takes around its own log count.
REFUSED_WAS=$({ grep -c 'the archive refuses a document the fast tier accepted' $LOGDIR/idx_f.log 2>/dev/null || true; } | head -1)
R "db.getSiblingDB(process.env.TC_DB).createCollection('$ONS',{collation:{locale:'en',strength:2},
     validator:{\$jsonSchema:{bsonType:'object',required:['email'],additionalProperties:false,
                properties:{_id:{},name:{},email:{bsonType:'string'}}}}})" >/dev/null
R "db.getSiblingDB(process.env.TC_DB).$ONS.insertMany([{_id:1,name:'Alice',email:'a@x'},
     {_id:2,name:'alice',email:'b@x'},{_id:3,name:'BOB',email:'c@x'}])" >/dev/null
for _ in $(seq 1 40); do
  [ "$(C "print(db.getSiblingDB(process.env.TC_DB).$ONS.countDocuments({}))")" = "3" ] && break
  sleep 0.5
done
chk "the archive's copy carries the collation"    "en" \
    "$(C "const c=db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'$ONS'})[0];
          print(c&&c.options&&c.options.collation?c.options.collation.locale:'none')")"
chk "and the validator"                           "true" \
    "$(C "const c=db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'$ONS'})[0];
          print(!!(c&&c.options&&c.options.validator))")"
chk "so the archive answers the same as the fast tier" "2" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$ONS.countDocuments({name:'alice'}))")"
# And what the client sees once the fast tier no longer holds them, which is
# what eviction leaves: the read falls through, and the archive is what answers.
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$ONS.deleteMany({})" >/dev/null
C "db.getSiblingDB(process.env.TC_META).checkpoints.deleteOne({_id:'test'})" >/dev/null
startFeeder
startRouter
chk "and the router still answers the same"       "2" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$ONS.countDocuments({name:'alice'}))")"

# Carrying the validator down is only safe because mirroring bypasses document
# validation. A tombstone is the document with a mark added, and for one at the
# 16 MB limit the body is dropped entirely, so a validator that refuses unknown
# properties refuses the tombstone. That is how mirroring stopped for every
# namespace once before, and this is the guard on the fix above rather than a
# check of the fix itself: with no validator in the archive it passes trivially.
R "db.getSiblingDB(process.env.TC_DB).$ONS.insertOne({_id:9,name:'carol',email:'d@x'})" >/dev/null
for _ in $(seq 1 40); do
  [ "$(C "print(db.getSiblingDB(process.env.TC_DB).$ONS.countDocuments({_id:9}))")" = "1" ] && break
  sleep 0.5
done
R "db.getSiblingDB(process.env.TC_DB).$ONS.deleteOne({_id:9})" >/dev/null
for _ in $(seq 1 40); do
  [ "$(C "print(db.getSiblingDB(process.env.TC_DB).$ONS.countDocuments({_id:9,_tcDeletedAt:{\$exists:true}}))")" = "1" ] && break
  sleep 0.5
done
chk "a delete still becomes a tombstone there"    "1" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$ONS.countDocuments({_id:9,_tcDeletedAt:{\$exists:true}}))")"
REFUSED_NOW=$({ grep -c 'the archive refuses a document the fast tier accepted' $LOGDIR/idx_f.log 2>/dev/null || true; } | head -1)
chk "and mirroring refused nothing"               "0" \
    "$((REFUSED_NOW - REFUSED_WAS))"

H "db.getSiblingDB(process.env.TC_DB).$ONS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$ONS.drop()" >/dev/null

fi
if inpart 2; then
echo "== a unique index the archive has and the fast tier does not =="
# The router reads the FAST TIER's unique indexes to know what to protect across
# both tiers, so while this is true it accepts a value the archive refuses. The
# feeder cannot mirror that document, says so once in an error nobody is reading
# at the time, and leaves it on the fast tier alone; the evictor will not remove
# it either, because a document the archive does not hold is never evicted.
LNS=tacct
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$LNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$LNS.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_META).keys.deleteMany({ns:process.env.TC_DB+'.$LNS'})" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).createCollection('$LNS');
   db.getSiblingDB(process.env.TC_DB).$LNS.createIndex({code:1},{unique:true,name:'code_u'})" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).createCollection('$LNS')" >/dev/null
chk "the archive has the constraint, the fast tier does not" "true/false" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$LNS.getIndexes().some(function (i) { return i.name === 'code_u' }))")/$(H "print(db.getSiblingDB(process.env.TC_DB).$LNS.getIndexes().some(function (i) { return i.name === 'code_u' }))")"
# Asked before the router starts, because the router's own indexer builds the
# fast tier's indexes from the archive's and would repair this on the way up.
chk "cline indexes calls it worse than slow"       "true" \
    "$(cline indexes --config $CFG --ns $DB.$LNS 2>&1 | grep -q 'worse than slow' && echo true || echo false)"
rm -f $LOGDIR/lost.log
cline router --config $CFG --log-file $LOGDIR/lost.log >/dev/null 2>&1 & LRP=$!
for _ in $(seq 1 30); do routerUp && break; sleep 1; done
chk "the router names it and the namespace"        "true" \
    "$(grep -qE "unique index the fast tier does not.*ns=$DB.$LNS" $LOGDIR/lost.log && echo true || echo false)"
chk "and says the document stays on the fast tier" "true" \
    "$(grep -q 'stays on the fast tier alone' $LOGDIR/lost.log && echo true || echo false)"
# And the router repairs it on the way up, which is why the tool was asked
# first: the indexer builds the fast tier's indexes from the archive's.
for _ in $(seq 1 20); do
  [ "$(H "print(db.getSiblingDB(process.env.TC_DB).$LNS.getIndexes().some(function (i) { return i.name === 'code_u' }))")" = "true" ] && break
  sleep 1
done
chk "and the indexer then builds it"               "true" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$LNS.getIndexes().some(function (i) { return i.name === 'code_u' }))")"
kill $LRP 2>/dev/null; wait $LRP 2>/dev/null

echo "== the same index still there, with unique gone =="
# The section above drops the fast tier's copy entirely. This one leaves an
# index of the same name and keys in place and takes only the unique off it,
# which is what a drop and a recreate through the router does, and it is worse
# in two ways.
#
# The indexer does not repair it: it builds what the fast tier does not have,
# and an index of that name is there, so the constraint is off until somebody
# acts rather than until the next router start. Measured: fast tier unique=false
# before a router start and a point read, and still false after.
#
# And `cline indexes` used to say nothing at all. absentFrom matches an index by
# name and then by key pattern and never looks at the options, so this one
# counted as present and the report printed "the archive can answer anything the
# fast tier can" over a constraint nothing was enforcing. The router's
# warnAboutLostConstraint compares the two tiers' sets of unique index names and
# had it right all along, so the two places that answer this question disagreed.
UNS=tacct
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$UNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$UNS.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_META).keys.deleteMany({ns:process.env.TC_DB+'.$UNS'})" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$UNS.insertOne({_id:1,code:'a'});
   db.getSiblingDB(process.env.TC_DB).$UNS.createIndex({code:1},{unique:true,name:'code_u'})" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).$UNS.insertOne({_id:1,code:'a'});
   db.getSiblingDB(process.env.TC_DB).$UNS.createIndex({code:1},{name:'code_u'})" >/dev/null
chk "same name on both tiers, unique on the archive only" "true/false" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$UNS.getIndexes().find(function (i) { return i.name === 'code_u' }).unique === true)")/$(H "print(db.getSiblingDB(process.env.TC_DB).$UNS.getIndexes().find(function (i) { return i.name === 'code_u' }).unique === true)")"
UREP=$(cline indexes --config $CFG --ns $DB.$UNS 2>&1)
chk "cline indexes names the index"                "true" \
    "$(echo "$UREP" | grep -q "the fast tier's copy is not unique" && echo true || echo false)"
chk "and does not call the tiers equivalent"       "false" \
    "$(echo "$UREP" | grep -q 'the archive can answer anything the fast tier can' && echo true || echo false)"
rm -f $LOGDIR/lostu.log
cline router --config $CFG --log-file $LOGDIR/lostu.log >/dev/null 2>&1 & URP=$!
for _ in $(seq 1 30); do routerUp && break; sleep 1; done
chk "the router says so too"                       "true" \
    "$(grep -qE "unique index the fast tier does not.*ns=$DB.$UNS" $LOGDIR/lostu.log && echo true || echo false)"
# A point read is what asks the indexer for the namespace.
R "db.getSiblingDB(process.env.TC_DB).$UNS.findOne({_id:1})" >/dev/null
sleep 8
chk "the indexer does not put unique back"         "false" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$UNS.getIndexes().find(function (i) { return i.name === 'code_u' }).unique === true)")"
# The consequence the report exists to warn about, measured rather than argued.
chk "so the router accepts a duplicate"            "ACCEPTED" \
    "$(R "try{db.getSiblingDB(process.env.TC_DB).$UNS.insertOne({_id:2,code:'a'});print('ACCEPTED')}catch(e){print('refused '+e.codeName)}")"
kill $URP 2>/dev/null; wait $URP 2>/dev/null
H "db.getSiblingDB(process.env.TC_DB).$UNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$UNS.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_META).keys.deleteMany({ns:process.env.TC_DB+'.$UNS'})" >/dev/null

echo "== both tiers unique, and still not the same constraint =="
# The case that was missed in both places, which is the one worth the most.
# unique on its own does not say which documents a constraint covers: a partial
# filter narrows it to the documents the filter matches, and a collation decides
# which values count as the same. Both tiers carrying a unique index of the same
# name was treated as agreement by `cline indexes` and by the router's
# warnAboutLostConstraint alike.
#
# Measured with {code: 1} unique on both tiers, the archive's filtered to
# {active: true} and the fast tier's to {active: true, vip: true}: two active
# non-vip documents sharing a code were both accepted through the router, the
# feeder logged the archive refusing the second, and afterwards the fast tier
# held two and the archive one. Nothing warned anywhere.
PNS=tacct
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$PNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$PNS.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_META).keys.deleteMany({ns:process.env.TC_DB+'.$PNS'})" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$PNS.createIndex({code:1},{unique:true,name:'code_u',partialFilterExpression:{active:true}})" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).$PNS.createIndex({code:1},{unique:true,name:'code_u',partialFilterExpression:{active:true,vip:true}})" >/dev/null
chk "both tiers carry a unique index of that name"  "true/true" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$PNS.getIndexes().find(function (i) { return i.name === 'code_u' }).unique === true)")/$(H "print(db.getSiblingDB(process.env.TC_DB).$PNS.getIndexes().find(function (i) { return i.name === 'code_u' }).unique === true)")"
PREP=$(cline indexes --config $CFG --ns $DB.$PNS 2>&1)
chk "cline indexes still names it"                  "true" \
    "$(echo "$PREP" | grep -q 'not the same way' && echo true || echo false)"
chk "and names both filters"                        "true" \
    "$(echo "$PREP" | grep -q 'against fast tier' && echo true || echo false)"
rm -f $LOGDIR/pdrift.log
cline router --config $CFG --log-file $LOGDIR/pdrift.log >/dev/null 2>&1 & PRP=$!
for _ in $(seq 1 30); do routerUp && break; sleep 1; done
chk "the router says so too"                        "true" \
    "$(grep -qE "a unique index enforces something different on each tier.*ns=$DB.$PNS" $LOGDIR/pdrift.log && echo true || echo false)"
kill $PRP 2>/dev/null; wait $PRP 2>/dev/null
# And the same filter on both must be quiet, or the warning is noise on every
# start and nobody reads it.
H "db.getSiblingDB(process.env.TC_DB).$PNS.dropIndex('code_u');
   db.getSiblingDB(process.env.TC_DB).$PNS.createIndex({code:1},{unique:true,name:'code_u',partialFilterExpression:{active:true}})" >/dev/null
chk "and says nothing once the filters match"       "false" \
    "$(cline indexes --config $CFG --ns $DB.$PNS 2>&1 | grep -q 'not the same way' && echo true || echo false)"
rm -f $LOGDIR/pdrift2.log
cline router --config $CFG --log-file $LOGDIR/pdrift2.log >/dev/null 2>&1 & PRQ=$!
for _ in $(seq 1 30); do routerUp && break; sleep 1; done
chk "nor does the router"                           "0" \
    "$(grep -c "a unique index enforces something different on each tier" $LOGDIR/pdrift2.log || true)"
kill $PRQ 2>/dev/null; wait $PRQ 2>/dev/null
H "db.getSiblingDB(process.env.TC_DB).$PNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$PNS.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_META).keys.deleteMany({ns:process.env.TC_DB+'.$PNS'})" >/dev/null

echo "== the command offered for a partial unique index rebuilds it whole =="
# --commands emitted {name, unique} and nothing else, so a unique index the
# archive limits to {active: true} was offered as a plain unique index on the
# same keys. That is a different and stricter constraint. The build fails
# outright when the collection holds two inactive documents sharing a code, and
# when it succeeds the fast tier refuses writes the archive accepts, which is an
# application that worked before the adoption and does not after.
#
# Checked by running what it prints, the way the archive's own section does: the
# proof is that the report goes quiet afterwards, because the two copies now
# enforce the same thing.
ENS=tacct
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$ENS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$ENS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$ENS.createIndex({code:1},{unique:true,name:'code_u',partialFilterExpression:{active:true}})" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).createCollection('$ENS')" >/dev/null
# The documents that make the difference bite: two sharing a code, neither
# active, which the archive's partial index allows and a full unique one does not.
H "db.getSiblingDB(process.env.TC_DB).$ENS.insertMany([{_id:1,code:'d',active:false},{_id:2,code:'d',active:false}])" >/dev/null
ECMD=$(cline indexes --config $CFG --ns $DB.$ENS --commands 2>&1 | grep 'createIndex(' | grep 'code_u')
chk "the command carries the partial filter"       "true" \
    "$(grep -q 'partialFilterExpression' <<<"$ECMD" && echo true || echo false)"
mongosh "$HOT" --quiet --eval "$ECMD" >/dev/null 2>&1
chk "and it builds on documents a full one refuses" "true" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$ENS.getIndexes().some(function (i) { return i.name === 'code_u' }))")"
chk "the rebuilt copy enforces the same constraint" "false" \
    "$(cline indexes --config $CFG --ns $DB.$ENS 2>&1 | grep -q 'not the same way' && echo true || echo false)"
H "db.getSiblingDB(process.env.TC_DB).$ENS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$ENS.drop()" >/dev/null
# The sparse half, which is the same defect one option along and was still there
# after the partial one was fixed. A sparse unique index constrains only the
# documents that have the field; a plain one treats every document missing it as
# holding null and allows exactly one of them, so emitting it without the flag
# offers the stricter index. The build fails outright on a collection where two
# documents lack the field, which is what these two are.
C "db.getSiblingDB(process.env.TC_DB).$ENS.createIndex({tag:1},{unique:true,name:'tag_s',sparse:true})" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).createCollection('$ENS')" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).$ENS.insertMany([{_id:11,n:'no tag here'},{_id:12,n:'nor here'}])" >/dev/null
SCMD=$(cline indexes --config $CFG --ns $DB.$ENS --commands 2>&1 | grep 'createIndex(' | grep 'tag_s')
chk "the command carries sparse"                   "true" \
    "$(grep -q 'sparse' <<<"$SCMD" && echo true || echo false)"
mongosh "$HOT" --quiet --eval "$SCMD" >/dev/null 2>&1
chk "and it builds where a plain unique one cannot" "true" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$ENS.getIndexes().some(function (i) { return i.name === 'tag_s' }))")"
chk "the two copies then enforce the same thing"   "false" \
    "$(cline indexes --config $CFG --ns $DB.$ENS 2>&1 | grep -q 'not the same way' && echo true || echo false)"
# The control: the report must have had something to say before the rebuild,
# otherwise the check above passes on a report that is quiet about everything.
H "db.getSiblingDB(process.env.TC_DB).$ENS.dropIndex('tag_s')" >/dev/null 2>&1
chk "and it did say so while the fast tier lacked it" "true" \
    "$(cline indexes --config $CFG --ns $DB.$ENS 2>&1 | grep -q 'tag_s' && echo true || echo false)"
H "db.getSiblingDB(process.env.TC_DB).$ENS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$ENS.drop()" >/dev/null

# The collation half, which is the riskier one to emit: listIndexes reports a
# collation with every default mongod filled in, version included, and that
# whole document is what gets pasted back into createIndex. Whether mongod
# accepts its own output is not something to assume.
C "db.getSiblingDB(process.env.TC_DB).$ENS.createIndex({code:1},{unique:true,name:'code_c',collation:{locale:'en',strength:2}})" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).createCollection('$ENS')" >/dev/null
CCMD=$(cline indexes --config $CFG --ns $DB.$ENS --commands 2>&1 | grep 'createIndex(' | grep 'code_c')
chk "the command carries the collation"            "true" \
    "$(grep -q 'collation' <<<"$CCMD" && echo true || echo false)"
mongosh "$HOT" --quiet --eval "$CCMD" >/dev/null 2>&1
chk "mongod accepts the collation it reported"     "true" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$ENS.getIndexes().some(function (i) { return i.name === 'code_c' }))")"
chk "and the two copies then agree"                "false" \
    "$(cline indexes --config $CFG --ns $DB.$ENS 2>&1 | grep -q 'not the same way' && echo true || echo false)"
H "db.getSiblingDB(process.env.TC_DB).$ENS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$ENS.drop()" >/dev/null

echo "== the same index name on two different key patterns =="
# An index does its work by its keys, and a name is a label. mongod lets two
# indexes on different keys share a name when the name is given explicitly, and
# the report used to take a matching name as proof the index was there.
#
# Measured with idx_a on {customer: 1} on the fast tier and idx_a on
# {unrelated: 1} on the archive: "the archive can answer anything the fast tier
# can", over an archive with no index on customer at all. That is the whole
# point of the command, reported backwards.
KNS=tacct
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$KNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$KNS.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).$KNS.createIndex({customer:1},{name:'idx_a'})" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$KNS.createIndex({unrelated:1},{name:'idx_a'})" >/dev/null
KREP=$(cline indexes --config $CFG --ns $DB.$KNS 2>&1)
chk "the archive is short the keys the fast tier has" "true" \
    "$(echo "$KREP" | grep -A2 'missing from the archive' | grep -q '{customer: 1}' && echo true || echo false)"
chk "and the fast tier the ones the archive has"      "true" \
    "$(echo "$KREP" | grep -A2 'missing from the FAST TIER' | grep -q '{unrelated: 1}' && echo true || echo false)"
chk "so the tiers are not called equivalent"          "false" \
    "$(echo "$KREP" | grep -q 'the archive can answer anything the fast tier can' && echo true || echo false)"
# The same keys under different names are the same index, and must stay quiet,
# or every collection whose indexes were built by hand reports a difference.
H "db.getSiblingDB(process.env.TC_DB).$KNS.dropIndex('idx_a')" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).$KNS.createIndex({unrelated:1},{name:'named_differently'})" >/dev/null
chk "the same keys under another name are the same index" "true" \
    "$(cline indexes --config $CFG --ns $DB.$KNS 2>&1 | grep -q 'the archive can answer anything the fast tier can' && echo true || echo false)"
H "db.getSiblingDB(process.env.TC_DB).$KNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$KNS.drop()" >/dev/null

echo "== a collection dropped through the router has to be built again =="
# The indexer records a namespace as done once the fast tier has the collection
# and its indexes, and never asks again. A drop makes that untrue. Without being
# told, it noticed only when a catalog listing happened to find the collection
# missing, which is a later and much weaker signal than the drop itself: until
# then the collection comes back with nothing but _id_, every query on it scans,
# and a unique index the archive still carries is not enforced on the fast tier
# at all.
#
# The same router throughout, because the point is what it does without being
# restarted. A restart repairs this and hides it.
DNS=tidxdrop
C "db.getSiblingDB(process.env.TC_DB).$DNS.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).$DNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$DNS.createIndex({code:1},{unique:true,name:'dropcode_u'})" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$DNS.insertOne({_id:1, code:'a'})" >/dev/null
rm -f $LOGDIR/idxdrop.log
cline router --config $CFG --log-file $LOGDIR/idxdrop.log >/dev/null 2>&1 & DRP=$!
for _ in $(seq 1 30); do routerUp && break; sleep 1; done
hasIdx() {
  H "print(db.getSiblingDB(process.env.TC_DB).$DNS.getIndexes().some(function (i) { return i.name === 'dropcode_u' }))"
}
for _ in $(seq 1 20); do [ "$(hasIdx)" = "true" ] && break; sleep 1; done
chk "the indexer builds it on the way up"          "true" "$(hasIdx)"
# Now drop it through the router, which is the signal that used to be ignored,
# and let the collection come back.
R "db.getSiblingDB(process.env.TC_DB).$DNS.drop()" >/dev/null
# Created again through the router, which is the other half of the signal.
# Ensure creates the collection as well as its indexes, so it must not be called
# on the drop itself: that would put back what the client had just removed. The
# create is where there is something to build.
#
# An implicit create, which is what an insert into a dropped collection is,
# sends no create command and so never reaches the branch this section is about.
# It is covered all the same, by the write path: every write into a tiered
# collection creates it the way the archive has it before the insert that would
# otherwise create it bare. The section below is the case that used not to be
# covered, where the drop itself never reached this router either.
R "db.getSiblingDB(process.env.TC_DB).createCollection('$DNS')" >/dev/null 2>&1
R "db.getSiblingDB(process.env.TC_DB).$DNS.insertOne({_id:2, code:'b'})" >/dev/null
for _ in $(seq 1 30); do [ "$(hasIdx)" = "true" ] && break; sleep 1; done
chk "and builds it again after a drop and create"   "true" "$(hasIdx)"
kill $DRP 2>/dev/null; wait $DRP 2>/dev/null
H "db.getSiblingDB(process.env.TC_DB).$DNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$DNS.drop()" >/dev/null

echo "== a collection the fast tier loses without the router hearing about it =="
# The twin of the section above, and the half that used not to correct itself.
#
# A drop this router forwards is one it knows about at once. A drop applied
# straight to the fast tier is not, and the memory that this namespace already
# has its collection and its indexes stands: the next write recreates the
# collection implicitly, with no collation, no validator and no index but _id_.
#
# Measured before the router followed the fast tier for DDL, on this exact
# collection: after the out-of-band drop the fast tier's copy came back with no
# collation and no unique index, and a minute later, once the router's own index
# listing had expired and been read again from a collection that no longer had
# one, an insert of a second alice was **accepted** against a unique constraint
# the application had relied on since before the adoption. Nothing in either
# tier's log mentioned it. It corrected itself only when something listed the
# catalog or the router was restarted, and neither is a thing an application
# does.
#
# The same router throughout, for the same reason as above: a restart repairs
# this and hides it.
ONS2=tidxoob
C "db.getSiblingDB(process.env.TC_DB).$ONS2.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).$ONS2.drop()" >/dev/null
# The adoption shape: the archive carries the application's own collation and
# unique index, and the fast tier has never held the collection.
C "db.getSiblingDB(process.env.TC_DB).createCollection('$ONS2', {collation:{locale:'en',strength:2}});
   db.getSiblingDB(process.env.TC_DB).$ONS2.createIndex({name:1},{unique:true});
   db.getSiblingDB(process.env.TC_DB).$ONS2.insertMany([{_id:1,name:'alice'},{_id:2,name:'bob'}])" >/dev/null
# A feeder as well as a router, which the section above does not need. The read
# at the end of this one is answered from the archive, and the archive is only
# the whole answer while something is mirroring into it: without a feeder the
# documents this section writes never reach it, and the check would report a
# correct router as a broken one.
rm -f $LOGDIR/idxoob.log
stopDaemons
# The checkpoint goes with the daemons. Everything this section does to the fast
# tier out of band is in the oplog, and a feeder resuming from an old position
# replays it: measured, the archive held four documents where the section had
# written three, which turned a check about the indexer into a check about
# whichever run had gone before.
C "db.getSiblingDB(process.env.TC_META).checkpoints.deleteOne({_id:'test'})" >/dev/null
startFeeder
cline router --config $CFG --log-file $LOGDIR/idxoob.log >/dev/null 2>&1 & ORP=$!
for _ in $(seq 1 30); do routerUp && break; sleep 1; done
# Say so when it did not come up, rather than letting the checks below describe
# it as something else.
#
# This section starts its own router instead of calling startRouter, and so
# skipped that function's FATAL. A router that never bound sent every write
# below to a closed port: the insert failed with ECONNREFUSED into /dev/null,
# and the section reported "carol reached the archive got=2 want=3" -- a
# mirroring failure, in a section about the indexer, with a feeder that was
# working perfectly. Measured once in a sweep and once by hand, and it cost an
# investigation into the feeder each time. The cause was 27100 still held by a
# router somebody else had left, which the log says plainly and no check read.
#
# Asked of mongosh directly rather than through R, and that is the difference
# between this guard working and not. R ends in `| tail -1`, so the pipeline's
# status is tail's and is zero however badly mongosh failed: written as
# `if ! R ...` this guard never fired once, and the section went on to report
# the same three misleading failures it was added to prevent.
if ! mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
     --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1; then
  echo "  FATAL  the router for this section never came up on $PORT"
  echo "         $(tail -1 $LOGDIR/idxoob.log 2>/dev/null | cut -c1-160)"
  exit 2
fi
oobShape() {
  H "const o=db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'$ONS2'})[0];
     const c=o&&o.options&&o.options.collation?o.options.collation.locale+'/'+o.options.collation.strength:'NONE';
     const u=db.getSiblingDB(process.env.TC_DB).$ONS2.getIndexes().filter(i=>i.unique).map(i=>i.name).join(',')||'NONE';
     print(c+' '+u)"
}
oobMirrored() { C "print(db.getSiblingDB(process.env.TC_DB).$ONS2.countDocuments({_tcDeletedAt:{\$exists:false}}))"; }
R "db.getSiblingDB(process.env.TC_DB).$ONS2.insertOne({_id:3,name:'carol'})" >/dev/null
for _ in $(seq 1 30); do [ "$(oobShape)" = "en/2 name_1" ] && break; sleep 1; done
chk "the first write builds it the way the archive has it" "en/2 name_1" "$(oobShape)"
# Mirrored before the drop, or the drop destroys the only copy of carol and the
# read at the end is short for a reason that has nothing to do with this.
for _ in $(seq 1 60); do [ "$(oobMirrored)" = "3" ] && break; sleep 0.5; done
chk "carol reached the archive before the drop"            "3" "$(oobMirrored)"

# Out of band, so no command reaches the router and no create follows: the write
# below is an implicit create, which is the shape an application produces and
# the one nothing used to cover.
H "db.getSiblingDB(process.env.TC_DB).$ONS2.drop()" >/dev/null
for _ in $(seq 1 20); do [ "$(H "print(db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'$ONS2'}).length)")" = "0" ] && break; sleep 0.5; done
sleep 2   # the router's own change stream carries the drop, in milliseconds
R "db.getSiblingDB(process.env.TC_DB).$ONS2.insertOne({_id:4,name:'dave'})" >/dev/null
for _ in $(seq 1 30); do [ "$(oobShape)" = "en/2 name_1" ] && break; sleep 1; done
chk "and so does the write after a drop it never saw"      "en/2 name_1" "$(oobShape)"
# The claim half of the same event: the archive still holds every document the
# fast tier lost, so the read has to answer in full rather than from a
# collection that was empty a moment ago.
for _ in $(seq 1 60); do [ "$(oobMirrored)" = "4" ] && break; sleep 0.5; done
chk "a read still answers from the archive in full"        "alice,bob,carol,dave" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$ONS2.find({},{name:1}).sort({_id:1}).toArray().map(d=>d.name).join(','))")"
kill $ORP 2>/dev/null; wait $ORP 2>/dev/null
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$ONS2.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$ONS2.drop()" >/dev/null

echo "== dropping a unique index has to reach both tiers =="
# DDL is not mirrored, so the drop used to reach the fast tier alone. From then
# on the router accepted a value the archive refused and the document stayed on
# the fast tier alone: measured, the fast tier held two and the archive one.
# The indexer put the index back on the next router start, so the constraint was
# off now and on again later, which is worse than either.
#
# A plain index is a different thing and must not follow. It is a decision about
# speed, the two tiers are allowed to differ, and an operator may keep one on
# the archive for the reads that fall through; cline indexes exists to report
# exactly that.
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$LNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$LNS.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_META).keys.deleteMany({ns:process.env.TC_DB+'.$LNS'})" >/dev/null
for U in "$HOT" "$COLD"; do
  mongosh "$U" --quiet --eval "const c=db.getSiblingDB('$DB').$LNS;
    db.getSiblingDB('$DB').createCollection('$LNS');
    c.createIndex({code:1},{unique:true,name:'code_u'});
    c.createIndex({owner:1},{name:'owner_1'})" >/dev/null 2>&1
done
startFeeder
startRouter
R "db.getSiblingDB(process.env.TC_DB).$LNS.insertOne({_id:1, code:'A', owner:'ann'})" >/dev/null
sleep 4
chk "the duplicate is refused while the index is there" "refused" \
    "$(R "try{db.getSiblingDB(process.env.TC_DB).$LNS.insertOne({_id:2, code:'A'});print('ACCEPTED')}catch(e){print('refused')}")"
R "db.getSiblingDB(process.env.TC_DB).$LNS.dropIndex('code_u')" >/dev/null 2>&1
chk "the archive dropped it too"                   "false" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$LNS.getIndexes().some(function (i) { return i.name === 'code_u' }))")"
# The plain index beside it is untouched, on both tiers.
R "db.getSiblingDB(process.env.TC_DB).$LNS.dropIndex('owner_1')" >/dev/null 2>&1
chk "a plain index is dropped only from the fast tier" "false/true" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$LNS.getIndexes().some(function (i) { return i.name === 'owner_1' }))")/$(C "print(db.getSiblingDB(process.env.TC_DB).$LNS.getIndexes().some(function (i) { return i.name === 'owner_1' }))")"
# And the point of all of it: the write the application is now entitled to make
# reaches the archive.
R "db.getSiblingDB(process.env.TC_DB).$LNS.insertOne({_id:3, code:'A', owner:'bo'})" >/dev/null 2>&1
sleep 6
chk "the duplicate is accepted now"                "2" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$LNS.countDocuments({code:'A'}))")"
chk "and it reached the archive"                   "2" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$LNS.countDocuments({code:'A',_tcDeletedAt:{\$exists:false}}))")"
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$LNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$LNS.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_META).keys.deleteMany({ns:process.env.TC_DB+'.$LNS'})" >/dev/null

echo "== a tiered collection that is not the same collection on both tiers =="
# The fast tier's copy is created with the archive's options before anything
# inserts into it, which is what keeps a collation working after an adoption.
# Two things get past that: an application insert can create the collection
# first, and a collMod through the router afterwards reaches the fast tier alone
# because DDL is not mirrored. Either way the two stop being the same
# collection, and a collation cannot be added to one that already holds
# documents.
#
# Measured: the archive created with {locale:'en',strength:2} answers
# countDocuments({name:'alice'}) with 2 and a fast tier created by an insert
# answers 1, so the answer depends on which tier served it. Nothing failed.
DNS=tdrift
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$DNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$DNS.drop()" >/dev/null
C "const d=db.getSiblingDB(process.env.TC_DB);
   d.createCollection('$DNS', {collation:{locale:'en',strength:2}});
   d.$DNS.insertMany([{_id:1,name:'Alice'},{_id:2,name:'alice'}])" >/dev/null
# The race, made deterministic: the application's insert creates it first.
H "db.getSiblingDB(process.env.TC_DB).$DNS.insertMany([{_id:1,name:'Alice'},{_id:2,name:'alice'}])" >/dev/null
chk "the two tiers answer the same query differently" "2/1" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$DNS.countDocuments({name:'alice'}))")/$(H "print(db.getSiblingDB(process.env.TC_DB).$DNS.countDocuments({name:'alice'}))")"
rm -f $LOGDIR/drift.log
cline router --config $CFG --log-file $LOGDIR/drift.log >/dev/null 2>&1 & DRP=$!
for _ in $(seq 1 30); do routerUp && break; sleep 1; done
chk "the router names the collection and the option" "true" \
    "$(grep -qE "ns=$DB.$DNS option=collation" $LOGDIR/drift.log && echo true || echo false)"
chk "and says which tier has what"                 "true" \
    "$(grep -qE 'archive=en/2 fast_tier=none' $LOGDIR/drift.log && echo true || echo false)"
kill $DRP 2>/dev/null; wait $DRP 2>/dev/null
# And a collection that matches must be quiet, or the warning is noise on every
# startup and nobody reads it.
H "db.getSiblingDB(process.env.TC_DB).$DNS.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).createCollection('$DNS', {collation:{locale:'en',strength:2}})" >/dev/null
rm -f $LOGDIR/drift2.log
cline router --config $CFG --log-file $LOGDIR/drift2.log >/dev/null 2>&1 & DRQ=$!
for _ in $(seq 1 30); do routerUp && break; sleep 1; done
chk "and says nothing once they match"             "0" \
    "$(grep -c "ns=$DB.$DNS" $LOGDIR/drift2.log || true)"
kill $DRQ 2>/dev/null; wait $DRQ 2>/dev/null
H "db.getSiblingDB(process.env.TC_DB).$DNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$DNS.drop()" >/dev/null

echo "== a validator must not be applied to what moves between the tiers =="
# A validator is a rule about what the application may write, and the fast tier
# applies it when the application writes. What reaches the archive afterwards is
# a copy of a document that already exists, plus the tombstone this project adds
# to record a deletion, and no schema was written with that field in mind.
#
# Measured with an ordinary $jsonSchema carrying additionalProperties: false.
# The first delete of a document in the collection made the archive refuse the
# tombstone, the batch never succeeded, and the feeder reopened its change
# stream on the same event fifteen times in a few seconds. Mirroring stopped for
# every namespace behind it: a write to another collection afterwards never
# reached the archive at all. One ordinary delete, and the archive stops
# receiving anything.
VNS=tval
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$VNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$VNS.drop()" >/dev/null
VSCHEMA="{validator:{\$jsonSchema:{bsonType:'object',required:['_id','name'],properties:{_id:{bsonType:'int'},name:{bsonType:'string'}},additionalProperties:false}}}"
H "db.getSiblingDB(process.env.TC_DB).createCollection('$VNS', $VSCHEMA)" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).createCollection('$VNS', $VSCHEMA)" >/dev/null
# The control: the archive really would refuse a tombstone on its own.
chk "the archive's validator refuses an extra field" "refused" \
    "$(C "const c=db.getSiblingDB(process.env.TC_DB).$VNS;
          c.insertOne({_id:1,name:'ann'});
          let r;
          try{c.updateOne({_id:1},{\$set:{_tcDeletedAt:new Date()}});r='ACCEPTED'}catch(e){r='refused'}
          c.deleteMany({});
          print(r)")"
startFeeder
H "db.getSiblingDB(process.env.TC_DB).$VNS.insertOne({_id:1,name:'ann'})" >/dev/null
for _ in $(seq 1 20); do
  [ "$(C "print(db.getSiblingDB(process.env.TC_DB).$VNS.countDocuments({}))")" = "1" ] && break
  sleep 0.5
done
chk "the insert reached the archive"              "1" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$VNS.countDocuments({}))")"
H "db.getSiblingDB(process.env.TC_DB).$VNS.deleteOne({_id:1})" >/dev/null
sleep 6
chk "and the deletion was recorded as a tombstone" "1" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$VNS.countDocuments({_tcDeletedAt:{\$exists:true}}))")"
# The consequence that makes this worth a check of its own: everything behind it.
H "db.getSiblingDB(process.env.TC_DB).orders.insertOne({_id:ObjectId(), vprobe:'after'})" >/dev/null
sleep 6
chk "and mirroring is still running behind it"    "1" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).orders.countDocuments({vprobe:'after'}))")"
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$VNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$VNS.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).orders.deleteMany({vprobe:'after'})" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).orders.deleteMany({vprobe:'after'})" >/dev/null

echo "== an index built through the router is on one tier, and it says so =="
# Nothing copies a plain index between the tiers and nothing should: an index
# describes the whole collection, and carrying every one of them on the archive
# gives back most of what tiering buys. `cline indexes` is the report that
# decision is made from, and it is a command somebody has to remember to run.
#
# What was missing is the moment. An application adding an index for a new query
# gets it on the fast tier, where the working set is, and every read that falls
# through runs on the archive without it. On a multi-terabyte archive that is
# minutes against milliseconds, which is `cline indexes`' own argument for
# existing, and until this the divergence was made by an ordinary application
# command with nobody watching.
IXNS=tidxsay
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$IXNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$IXNS.drop()" >/dev/null
rm -f $LOGDIR/idx_r.log
startRouter
R "db.getSiblingDB(process.env.TC_DB).$IXNS.insertMany([{_id:1,grp:'a',at:new Date()},{_id:2,grp:'b',at:new Date()}])" >/dev/null
R "print(db.getSiblingDB(process.env.TC_DB).$IXNS.createIndex({grp:1},{name:'grp_1'}))" >/dev/null
sleep 2
chk "the fast tier has it"                             "true" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$IXNS.getIndexes().some(i=>i.name==='grp_1'))")"
# Caught, because getIndexes on a collection the archive does not hold throws,
# and "the archive does not have this index" is true either way. No feeder runs
# in this section, so the archive has never heard of the namespace at all.
chk "and the archive does not"                         "false" \
    "$(C "try{ print(db.getSiblingDB(process.env.TC_DB).$IXNS.getIndexes().some(i=>i.name==='grp_1')) }catch(e){ print('false') }")"
chk "the router said which index and which namespace"  "true" \
    "$(grep 'the archive does not have one over the same fields' $LOGDIR/idx_r.log | grep -q "grp_1" && echo true || echo false)"
# Once, not once per build. A client that recreates an index in a loop must not
# fill the log, and building an index is rare enough that once is generous.
R "print(db.getSiblingDB(process.env.TC_DB).$IXNS.createIndex({grp:1},{name:'grp_1'}))" >/dev/null
sleep 2
chk "and said it once rather than per build"           "1" \
    "$(grep -c 'the archive does not have one over the same fields' $LOGDIR/idx_r.log)"
# By key rather than by name, because an archive index over the same fields
# under another name serves the read exactly as well, and a warning an operator
# checks and finds nothing wrong with is how a warning stops being read.
C "db.getSiblingDB(process.env.TC_DB).$IXNS.createIndex({at:1},{name:'archive_at'})" >/dev/null
R "print(db.getSiblingDB(process.env.TC_DB).$IXNS.createIndex({at:1},{name:'fast_at'}))" >/dev/null
sleep 2
chk "an archive index under another name is enough"    "1" \
    "$(grep -c 'the archive does not have one over the same fields' $LOGDIR/idx_r.log)"
# And a collection nothing tiers is the fast tier's alone, so there is no
# archive read to be slow.
R "db.getSiblingDB(process.env.TC_DB).tidxsayuntiered.insertOne({a:1});
   print(db.getSiblingDB(process.env.TC_DB).tidxsayuntiered.createIndex({a:1}))" >/dev/null
sleep 2
chk "and nothing is said for a namespace it manages not" "1" \
    "$(grep -c 'the archive does not have one over the same fields' $LOGDIR/idx_r.log)"
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$IXNS.drop(); db.getSiblingDB(process.env.TC_DB).tidxsayuntiered.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$IXNS.drop()" >/dev/null

echo "== an index declared before the archive held its collection =="
# The router records every index the application declares, on the archive, so
# a fast tier rebuilt from the archive gets them back, and each record names
# the archive's collection so a later collection of the same name does not.
# A collection created through the router is on the fast tier first, and its
# indexes are recorded before the archive has a collection to name. Those
# records were taken as belonging to whatever collection of that name came
# later: on the Docker test box a suite's collection, dropped straight on both
# tiers and seeded again on the archive, got back an index a previous run had
# declared. So a record is stamped once the archive holds its collection, and
# one never stamped is not put on a collection the archive holds.
SNS=tidxstamp
IDXROW="const r = db.getSiblingDB('$META').indexdefs.findOne({'_id.ns': process.env.TC_DB + '.$SNS', '_id.name': 'code_u'});
        print(r === null ? 'none' : (r.archiveUUID ? 'stamped' : 'unstamped'))"
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$SNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$SNS.drop()" >/dev/null
# The records a previous run left are kept, on purpose: one stamped with that
# run's collection must lose its stamp when the index is declared again on a
# collection the archive does not hold, and that is the first check below.
startRouter
R "db.getSiblingDB(process.env.TC_DB).$SNS.insertOne({_id:1,code:1});
   db.getSiblingDB(process.env.TC_DB).$SNS.createIndex({code:1},{name:'code_u',unique:true})" >/dev/null
sleep 2
chk "an index declared with no archive collection is recorded unstamped" "unstamped" "$(C "$IDXROW")"
# The collection goes, out of band on both tiers, and another of the same name
# arrives on the archive, holding the same code twice, which the old unique
# index would have refused.
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$SNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$SNS.insertMany([{_id:9,code:7},{_id:10,code:8}])" >/dev/null
startRouter
chk "a write to the new collection is accepted"        "true" \
    "$(R "try { db.getSiblingDB(process.env.TC_DB).$SNS.insertOne({_id:11,code:7}); print(true) } catch (e) { print(e.codeName || e.message) }")"
chk "and the old unique index was not put on it"       "false" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$SNS.getIndexes().some(i=>i.name==='code_u'))")"
chk "and the record that could not be placed is gone"  "none" "$(C "$IDXROW")"
# The other half: a record made before its collection reached the archive is
# stamped once it has, within the minute the router checks on, so a rebuild
# from the archive still puts it back.
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$SNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$SNS.drop()" >/dev/null
startRouter
R "db.getSiblingDB(process.env.TC_DB).$SNS.insertOne({_id:1,code:1});
   db.getSiblingDB(process.env.TC_DB).$SNS.createIndex({code:1},{name:'code_u',unique:true})" >/dev/null
sleep 2
chk "recorded unstamped again"                         "unstamped" "$(C "$IDXROW")"
C "db.getSiblingDB(process.env.TC_DB).$SNS.insertOne({_id:1,code:1})" >/dev/null
STAMPED=unstamped
for _ in $(seq 1 45); do
  STAMPED=$(C "$IDXROW"); [ "$STAMPED" = stamped ] && break
  sleep 2
done
chk "and stamped once the archive holds the collection" "stamped" "$STAMPED"
stopDaemons
H "db.getSiblingDB(process.env.TC_DB).$SNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$SNS.drop()" >/dev/null

stopDaemons
fi
echo
echo "================================"
echo "PASS $PASS   FAIL $FAIL"
[ $FAIL -gt 0 ] && printf 'failed: %s\n' "${FAILED[*]}"
exit $FAIL
