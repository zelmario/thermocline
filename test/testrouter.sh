#!/bin/bash
# Functional tests of every router behaviour, through the wire protocol.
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
# A database with nothing tiered in it, for the section that checks it is named.
LOSTDB=${DB}_lost; export TC_LOSTDB=$LOSTDB
# Tiered end to end and used by nothing else, so the catalog section can drop
# the whole database on the fast tier.
DB3=${DB3:-catdb}; export TC_DB3=$DB3
P1=$((PORT+1)); P2=$((PORT+2)); P3=$((PORT+3)); PDASH=$((PORT+10)); PALT=$((PORT+17))
CFG=${CFG:-$WDIR/cline.yaml}
HOT=${HOT:-'mongodb://dba:secret@172.24.0.5:27017,172.24.0.6:27017,172.24.0.7:27017/?replicaSet=rsHot&authSource=admin'}
COLD=${COLD:-'mongodb://dba:secret@172.24.0.3:27017,172.24.0.4:27017,172.24.0.2:27017/?replicaSet=rsCold&authSource=admin'}
PASS=0; FAIL=0; declare -a FAILED
chk() { # chk NAME EXPECTED ACTUAL
  if [ "$2" = "$3" ]; then PASS=$((PASS+1)); printf '  PASS  %-46s %s\n' "$1" "$3"
  else FAIL=$((FAIL+1)); FAILED+=("$1"); printf '  FAIL  %-46s got=%s want=%s\n' "$1" "$3" "$2"; fi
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

H 'db.getSiblingDB(process.env.TC_DB).tprobe_out.drop()' >/dev/null 2>&1
# A router's startup report reads both catalogs, and under a four-worker sweep
# that took 6.2s where this used to sleep 5: the check then failed on a refused
# connection rather than on anything the router answered.
waitListening() { for _ in $(seq 1 60); do
    mongosh --port $1 -u dba -p secret --authenticationDatabase admin --quiet \
      --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && return 0; sleep 0.5; done
  echo "  WARN  the router on $1 never answered"; }
echo "== setup: clean collections, feeder + router running =="
pkill -f "cline feeder --config $WDIR/|cline router --config $WDIR/"; sleep 2
H 'db.getSiblingDB(process.env.TC_DB).tprobe.drop(); db.getSiblingDB(process.env.TC_DB).tacct.drop()' >/dev/null
C 'db.getSiblingDB(process.env.TC_DB).tprobe.drop(); db.getSiblingDB(process.env.TC_DB).tacct.drop()' >/dev/null
C 'db.getSiblingDB(process.env.TC_META).watermarks.deleteMany({})' >/dev/null
H 'db.getSiblingDB(process.env.TC_META).keys.deleteMany({})' >/dev/null
FLOGAT=$(cat $LOGDIR/f.log 2>/dev/null | wc -l)
cline feeder --config $CFG --log-file $LOGDIR/f.log &
FP=$!
cline router --config $CFG --log-file $LOGDIR/r.log &
RP=$!
# Waited on, not slept: the first router took 9.1s to listen in a sweep on
# 2026-10-02 with swap in use, and the first check failed on a refused
# connection after the six this used to sleep. The same fault as the strict
# section's below, fixed there and not here.
waitListening $PORT
# And the feeder, which resumes from this worker's checkpoint and reads the
# fast tier's oplog forward to it before its first event. On 2026-11-10, after
# two hours of YCSB on the box, that took 18s and the first mirroring check
# looked at the archive before the feeder had started.
for _ in $(seq 120); do
  tail -n +$((FLOGAT+1)) $LOGDIR/f.log 2>/dev/null | grep -q 'msg=mirroring' && break
  sleep 1
done
tail -n +$((FLOGAT+1)) $LOGDIR/f.log 2>/dev/null | grep -q 'msg=mirroring' \
  || echo "  WARN  the feeder never started mirroring"

echo "== hello / handshake =="
chk "presents as mongos (isdbgrid)" "isdbgrid" "$(R 'print(db.hello().msg)')"
chk "hides the replica set name"    "undefined" "$(R 'print(typeof db.hello().setName)')"

echo "== writes and mirroring =="
R 'db.getSiblingDB(process.env.TC_DB).tprobe.insertMany([{_id:1,v:"a"},{_id:2,v:"b"},{_id:3,v:"c"}])' >/dev/null
sleep 4
chk "insert reaches the fast tier"  "3" "$(H 'print(db.getSiblingDB(process.env.TC_DB).tprobe.countDocuments({}))')"
chk "feeder mirrors to the archive" "3" "$(C 'print(db.getSiblingDB(process.env.TC_DB).tprobe.countDocuments({}))')"

echo "== read miss and copy-up =="
H 'db.getSiblingDB(process.env.TC_DB).tprobe.deleteOne({_id:2})' >/dev/null   # feeder will tombstone; use an archive-only doc instead
C 'db.getSiblingDB(process.env.TC_DB).tprobe.insertOne({_id:9,v:"archived-only"})' >/dev/null
chk "point lookup finds an archived doc" "archived-only" "$(R 'const d=db.getSiblingDB(process.env.TC_DB).tprobe.findOne({_id:9}); print(d?d.v:"MISSING")')"
sleep 2
chk "and it was copied up"          "archived-only" "$(H 'const d=db.getSiblingDB(process.env.TC_DB).tprobe.findOne({_id:9}); print(d?d.v:"MISSING")')"

echo "== a point read is the whole query, not just the _id =="
# An _id equality names at most one document, which is why a point lookup skips
# the completeness guard. It never justified answering a different question, and
# the miss used to be resolved by reading the document by its _id and handing it
# back: the rest of the filter, the projection and the skip all went missing.
C 'db.getSiblingDB(process.env.TC_DB).tprobe.insertOne({_id:11,v:"untouched"})' >/dev/null
chk "a predicate the document fails returns nothing" "null" "$(R 'const d=db.getSiblingDB(process.env.TC_DB).tprobe.findOne({_id:11,v:"nosuchvalue"}); print(d?d.v:null)')"
sleep 2
# And nothing was promoted. The copy-up exists because the client just read the
# document, so it is hot; a read that returned no rows leaves nothing hot, and
# copying up anyway writes into the fast tier for nobody and announces it on
# every change stream watching the collection.
chk "and the fast tier was left alone"               "MISSING" "$(H 'const d=db.getSiblingDB(process.env.TC_DB).tprobe.findOne({_id:11}); print(d?d.v:"MISSING")')"
chk "a projection is applied to it"                  "1"       "$(R 'const d=db.getSiblingDB(process.env.TC_DB).tprobe.findOne({_id:11},{_id:0,v:1}); print(d?Object.keys(d).length:"MISSING")')"
C 'db.getSiblingDB(process.env.TC_DB).tprobe.insertOne({_id:12,v:"skipme"})' >/dev/null
chk "a skip past the only match returns nothing"     "0"       "$(R 'print(db.getSiblingDB(process.env.TC_DB).tprobe.find({_id:12}).skip(1).toArray().length)')"
# batchSize zero asks for a cursor and no documents yet, which drivers do. The
# hand-built reply put the document in the first batch regardless.
C 'db.getSiblingDB(process.env.TC_DB).tprobe.insertOne({_id:13,v:"cursored"})' >/dev/null
# Both commands go through one explicit session, and that is not tidiness. Two
# separate runCommand calls each take an implicit session from the driver's
# pool, and a getMore from a different session than the one that opened the
# cursor is refused -- by mongod and by the router alike. The pool usually hands
# back the same session, so this passed for months and then failed under a
# parallel sweep with "cursor id ... was not created by the authenticated user
# or was created in another session", which reads exactly like a router defect
# and is the driver doing what it says it does.
chk "a cursor asked for with no first batch"         "0/cursored" "$(R 'const s=db.getMongo().startSession();
  const d=s.getDatabase(process.env.TC_DB);
  const c=d.runCommand({find:"tprobe",filter:{_id:13},batchSize:0});
  const n=c.cursor.firstBatch.length;
  const m=d.runCommand({getMore:c.cursor.id,collection:"tprobe"});
  print(n+"/"+((m.cursor&&m.cursor.nextBatch.length)?m.cursor.nextBatch[0].v:"NOTHING"));
  s.endSession()')"

echo "== write miss and copy-up =="
C 'db.getSiblingDB(process.env.TC_DB).tprobe.insertOne({_id:10,v:"old"})' >/dev/null
chk "update on an archived doc matches 1" "1" "$(R 'print(db.getSiblingDB(process.env.TC_DB).tprobe.updateOne({_id:10},{$set:{v:"new"}}).matchedCount)')"
chk "and the fast tier now holds it"      "new" "$(H 'const d=db.getSiblingDB(process.env.TC_DB).tprobe.findOne({_id:10}); print(d?d.v:"MISSING")')"

echo "== tombstones are not resurrected =="
R 'db.getSiblingDB(process.env.TC_DB).tprobe.deleteOne({_id:1})' >/dev/null
sleep 4
chk "archive keeps a deleted doc"   "true"  "$(C 'print(!!db.getSiblingDB(process.env.TC_DB).tprobe.findOne({_id:1}))')"
chk "but marks it deleted"          "true"  "$(C 'print(!!db.getSiblingDB(process.env.TC_DB).tprobe.findOne({_id:1})._tcDeletedAt)')"
chk "and the router will not return it" "null" "$(R 'print(db.getSiblingDB(process.env.TC_DB).tprobe.findOne({_id:1}))')"

echo "== completeness: archive fallback =="
cline watermark --config $CFG --ns $DB.tprobe --complete-from 2030-01-01T00:00:00Z >/dev/null
sleep 7
LIVE=$(C 'print(db.getSiblingDB(process.env.TC_DB).tprobe.countDocuments({_tcDeletedAt:{$exists:false}}))')
chk "countDocuments matches the archive" "$LIVE" "$(R 'print(db.getSiblingDB(process.env.TC_DB).tprobe.countDocuments({}))')"
chk "find itcount matches"               "$LIVE" "$(R 'print(db.getSiblingDB(process.env.TC_DB).tprobe.find({}).itcount())')"
chk "sort+skip+limit works"              "1"     "$(R 'print(db.getSiblingDB(process.env.TC_DB).tprobe.find({}).sort({_id:1}).skip(1).limit(1).itcount())')"

echo "== cursor paging through the archive =="
chk "batched find returns every doc" "$LIVE" "$(R 'let n=0; const c=db.getSiblingDB(process.env.TC_DB).tprobe.find({}).batchSize(2); while(c.hasNext()){c.next();n++} print(n)')"

echo "== whose cursor is it =="
# A cursor over an archive answer belongs to this router, and it is served from a
# registry shared by every connection, because a real MongoDB cursor is
# server-scoped and a driver's pool sends the getMore from whichever connection
# is free. What has to scope it is what scopes it in mongod: the user, the
# session, and the collection named.
#
# The ids used to run in sequence from 2^62, so the first was always 2^62+1, and
# nothing else was checked. A second connection could name it and be handed the
# first client's documents. See test/cursorowner for the client that found it.
CID=$(R 'const r=db.getSiblingDB(process.env.TC_DB).runCommand({find:"tprobe",filter:{},batchSize:2}); print(r.cursor.id.toString())')
chk "the router owns this cursor"          "true"     "$(awk -v id="$CID" 'BEGIN{print (id+0 > 4611686018427387904) ? "true" : "false"}')"
# A second mongosh is a second connection and a second session, which is exactly
# what mongod refuses: "for cursors created inside a session, you cannot call
# getMore outside the session".
# mongosh throws on ok:0 rather than returning the reply, so the code has to be
# read off the exception. A check written without this catch can never pass, and
# reads as the product failing.
STEAL=$(R "try{ const r=db.getSiblingDB(process.env.TC_DB).runCommand({getMore:NumberLong('$CID'),collection:'tprobe'});
             print(r.ok===1?'READ '+r.cursor.nextBatch.length:r.code+' '+r.codeName) }
           catch(e){ print(e.code+' '+e.codeName) }")
chk "another session cannot read it"       "13 Unauthorized" "$STEAL"
# And the collection has to be the cursor's. mongod has refused a mismatch since
# at least 6.0, measured.
WRONGNS=$(R "const r=db.getSiblingDB(process.env.TC_DB).runCommand({find:'tprobe',filter:{},batchSize:2});
             try{ const g=db.getSiblingDB(process.env.TC_DB).runCommand({getMore:r.cursor.id,collection:'tprobeXX'});
                  print(g.ok===1?'READ':g.code+' '+g.codeName) }
             catch(e){ print(e.code+' '+e.codeName) }")
chk "a getMore naming another collection"  "13 Unauthorized" "$WRONGNS"
# A cursor id nobody minted: an expired one, or one another router opened. The
# router cannot tell those apart, because a cursor id says nothing about who
# minted it, so it says both and how to rule one out. The limitation this
# closes was written as "it cannot tell you more than that", and what it could
# not tell was *which*, not *anything*.
LOST=$(R "try{ const r=db.getSiblingDB(process.env.TC_DB).runCommand({getMore:NumberLong('1234567890123456'),collection:'tprobe'});
             print(r.code + ' ' + ((r.errmsg||'').indexOf('another router opened') >= 0 ? 'EXPLAINED' : 'BARE')) }
           catch(e){ print(e.code + ' ' + ((e.message||'').indexOf('another router opened') >= 0 ? 'EXPLAINED' : 'BARE')) }")
chk "an unknown cursor id is explained"    "43 EXPLAINED" "$LOST"
# The control: one client, one session, its own cursor, paged to the end. This is
# the case the three checks above must not have broken.
# Says what went wrong rather than -1. A paging failure here is worth
# distinguishing from a wrong count, and the first version of this collapsed
# every error to the same number, which said nothing about whether the cursor
# had been refused, had expired, or the router had gone away.
# In one explicit session, not two implicit ones. find and getMore issued as
# separate runCommand calls each get their own implicit session from the
# driver's pool, and the pool usually hands back the same one, which is why this
# passed for months and failed twice under a parallel sweep. mongod enforces the
# same rule the router does: a getMore must come from the session that created
# the cursor. Two runCommands do not guarantee that, so the check was asking for
# something no driver promises.
OWN=$(R "let n=0; const s=db.getMongo().startSession();
         const db2=s.getDatabase(process.env.TC_DB);
         let r=db2.runCommand({find:'tprobe',filter:{},batchSize:2});
         n+=r.cursor.firstBatch.length;
         let id=r.cursor.id;
         let err='';
         while(id.toString()!=='0'){ let g;
           try{ g=db2.runCommand({getMore:id,collection:'tprobe',batchSize:2}) }
           catch(e){ err='threw after '+n+': '+String(e.message).substring(0,60); break }
           if(g.ok!==1){ err='not ok after '+n+': '+g.code+' '+g.codeName; break }
           n+=g.cursor.nextBatch.length; id=g.cursor.id }
         s.endSession();
         print(err || n)")
chk "its own session pages to the end"     "$LIVE" "$OWN"

echo "== the archive's sense of time must not follow the reply out =="
# $clusterTime and operationTime describe the cluster that produced them, and
# the two tiers are different clusters with different signing keys. A driver
# gossips the $clusterTime it is given back on its next command, so an archive
# reply passed through whole leaves the session speaking the archive's time to
# the fast tier, which answers "No keys found for HMAC that is valid for time".
#
# The failure lands on the *next* command, which is what makes it hard to see:
# the count is correct and then an unrelated command fails. count and distinct
# were the two that forwarded the archive's reply verbatim; find and aggregate
# build their own, which is why only these two ever did it.
cline watermark --config $CFG --ns $DB.tprobe --clear >/dev/null 2>&1
LEAK=$(R "const d=db.getSiblingDB(process.env.TC_DB);
  function after(label, f) {
    try { f() } catch(e) { return label+':fallback-failed' }
    try { d.tprobe.find({_id:'no-such'}).itcount(); return '' }
    catch(e) { return label+':'+String(e.message).slice(0,40) }
  }
  const bad = [
    after('count', ()=>d.tprobe.estimatedDocumentCount()),
    after('distinct', ()=>d.tprobe.distinct('n').length),
    after('find', ()=>d.tprobe.find({n:{\$gte:0}}).itcount()),
    after('aggregate', ()=>d.tprobe.countDocuments({})),
  ].filter(x=>x);
  print(bad.length ? bad.join(' | ') : 'none')")
chk "no fallback leaves the session broken"        "none" "$LEAK"

echo "== unique index across tiers =="
H 'db.getSiblingDB(process.env.TC_DB).tacct.drop(); db.getSiblingDB(process.env.TC_DB).tacct.createIndex({email:1},{unique:true})' >/dev/null
H 'db.getSiblingDB(process.env.TC_META).keys.deleteMany({ns:process.env.TC_DB+".tacct"})' >/dev/null
R 'db.getSiblingDB(process.env.TC_DB).tacct.insertOne({_id:1,email:"z@x.com"})' >/dev/null
sleep 4
# Simulate an eviction rather than a delete. Deleting through the router would
# make the feeder tombstone the archive copy, which frees the key correctly and
# tests the opposite thing. A real eviction leaves the archive copy live, so the
# feeder must not see this removal at all.
kill $FP 2>/dev/null; wait $FP 2>/dev/null
H 'db.getSiblingDB(process.env.TC_DB).tacct.deleteOne({_id:1})' >/dev/null
C 'db.getSiblingDB(process.env.TC_META).checkpoints.deleteOne({_id:"test"})' >/dev/null
cline feeder --config $CFG --log-file $LOGDIR/f.log & FP=$!
sleep 5
chk "archive still holds the original"     "true"  "$(C 'const d=db.getSiblingDB(process.env.TC_DB).tacct.findOne({_id:1}); print(!!d && !d._tcDeletedAt)')"
chk "duplicate of an evicted key rejected" "11000" "$(R 'try{db.getSiblingDB(process.env.TC_DB).tacct.insertOne({_id:2,email:"z@x.com"});print("ACCEPTED")}catch(e){print(e.code||e.message.substring(0,20))}')"
chk "a fresh key is still accepted"        "ok"    "$(R 'try{db.getSiblingDB(process.env.TC_DB).tacct.insertOne({_id:3,email:"new@x.com"});print("ok")}catch(e){print(e.code)}')"
# And the other half: once the original is genuinely deleted the key frees up.
C 'db.getSiblingDB(process.env.TC_DB).tacct.updateOne({_id:1},{$set:{_tcDeletedAt:new Date()}})' >/dev/null
chk "a deleted original frees its key"     "ok"    "$(R 'try{db.getSiblingDB(process.env.TC_DB).tacct.insertOne({_id:4,email:"z@x.com"});print("ok")}catch(e){print(e.code)}')"

echo "== bulk insert keeps mongod semantics =="
H 'db.getSiblingDB(process.env.TC_DB).tacct.drop(); db.getSiblingDB(process.env.TC_DB).tacct.createIndex({email:1},{unique:true})' >/dev/null
H 'db.getSiblingDB(process.env.TC_META).keys.deleteMany({ns:process.env.TC_DB+".tacct"})' >/dev/null
R 'db.getSiblingDB(process.env.TC_DB).tacct.insertOne({_id:"seed",email:"taken@x.com"})' >/dev/null
R 'try{db.getSiblingDB(process.env.TC_DB).tacct.insertMany([{_id:"b1",email:"n1@x.com"},{_id:"b2",email:"taken@x.com"},{_id:"b3",email:"n3@x.com"}],{ordered:false})}catch(e){}' >/dev/null
chk "unordered inserts the good documents" "true,false,true" "$(H 'print(["b1","b2","b3"].map(i=>!!db.getSiblingDB(process.env.TC_DB).tacct.findOne({_id:i})).join(","))')"
H 'db.getSiblingDB(process.env.TC_DB).tacct.deleteMany({_id:{$in:["b1","b3"]}})' >/dev/null
H 'db.getSiblingDB(process.env.TC_META).keys.deleteMany({ns:process.env.TC_DB+".tacct"})' >/dev/null
R 'db.getSiblingDB(process.env.TC_DB).tacct.insertOne({_id:"seed2",email:"taken2@x.com"})' >/dev/null
R 'try{db.getSiblingDB(process.env.TC_DB).tacct.insertMany([{_id:"o1",email:"p1@x.com"},{_id:"o2",email:"taken2@x.com"},{_id:"o3",email:"p3@x.com"}],{ordered:true})}catch(e){}' >/dev/null
chk "ordered stops at the first clash" "true,false,false" "$(H 'print(["o1","o2","o3"].map(i=>!!db.getSiblingDB(process.env.TC_DB).tacct.findOne({_id:i})).join(","))')"

echo "== transactions =="
C 'db.getSiblingDB(process.env.TC_DB).tprobe.insertOne({_id:20,v:"txn"})' >/dev/null
chk "transaction replays after a copy-up" "1" "$(R 'const s=db.getMongo().startSession(); let a=0; try{ s.withTransaction(()=>{a++; const r=s.getDatabase(process.env.TC_DB).tprobe.updateOne({_id:20},{$set:{v:"txn2"}}); if(r.matchedCount!==1) throw new Error("miss");}); print(a>1?1:0);}catch(e){print("FAILED")} s.endSession()')"

echo "== \$out runs against the archive =="
# The input reaches past what the fast tier holds, so it is read from the
# archive and the write stage is performed on the fast tier, where the
# application will look for the result.
chk "\$out on incomplete input runs"    "ok"    "$(R 'try{db.getSiblingDB(process.env.TC_DB).tprobe.aggregate([{$group:{_id:null,n:{$sum:1}}},{$out:"tprobe_out"}]).toArray(); print("ok")}catch(e){print(e.message.substring(0,50))}')"
chk "and the result is on the fast tier" "true"  "$(H 'print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().includes("tprobe_out"))')"
# Recomputed here, not reused from earlier: the transaction section above adds
# a document to the archive, so the count taken before it is already stale.
NOWLIVE=$(C 'print(db.getSiblingDB(process.env.TC_DB).tprobe.countDocuments({_tcDeletedAt:{$exists:false}}))')
chk "and it counted every document"      "$NOWLIVE" "$(H 'const d=db.getSiblingDB(process.env.TC_DB).tprobe_out.findOne({}); print(d?d.n:"MISSING")')"

kill $RP 2>/dev/null; wait $RP 2>/dev/null

echo "== a view the archive has never heard of =="
# A view created through the router is given to the archive as it is created. Two
# kinds are not: one that predates that being true, and one an operator made
# straight on the fast tier, which is what the adoption runbook tells them to do.
# Both matter twice over. Repointing the application at the archive is what
# rollback is, and a view the archive has never heard of is an error there. And a
# read through a view the fast tier cannot answer goes to the archive only when
# the archive holds the same view.
VNS=tprobe
H "db.getSiblingDB(process.env.TC_DB).vstart.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).vstart.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).createView('vstart','$VNS',[{\$match:{n:{\$exists:true}}}])" >/dev/null
chk "the archive does not have it"        "none" \
    "$(C "const c=db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'vstart'})[0]; print(c?c.type:'none')")"
# A router starting is what notices. Its own port, so the one this suite has been
# using stays up for everything after this.
cline router --config $CFG --listen 0.0.0.0:$P3 --log-file $LOGDIR/rv.log &
VP=$!; waitListening $P3
chk "a router starting gives it to the archive" "view" \
    "$(C "const c=db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'vstart'})[0]; print(c?c.type:'none')")"
chk "and reads the same collection it did here" "$VNS" \
    "$(C "const c=db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'vstart'})[0]; print(c&&c.options?c.options.viewOn:'none')")"
kill $VP 2>/dev/null; wait $VP 2>/dev/null
H "db.getSiblingDB(process.env.TC_DB).vstart.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).vstart.drop()" >/dev/null

echo "== completeness: strict =="
sed 's/completeness: archive/completeness: strict/' $CFG > $WDIR/strict.yaml
cline router --config $WDIR/strict.yaml --listen 0.0.0.0:$P1 --log-file $LOGDIR/rs.log &
SP=$!; waitListening $P1
S() { mongosh --port $P1 -u dba -p secret --authenticationDatabase admin --quiet --eval "$1" 2>&1 | tail -1; }
chk "strict refuses an incomplete find" "refused" "$(S 'try{db.getSiblingDB(process.env.TC_DB).tprobe.find({}).itcount(); print("ALLOWED")}catch(e){print(e.message.match(/refusing/)?"refused":"other")}')"
kill $SP 2>/dev/null; wait $SP 2>/dev/null

echo "== completeness: permissive =="
sed 's/completeness: archive/completeness: permissive/' $CFG > $WDIR/perm.yaml
# Truncated first. A router appends, so a check that greps this for a line the
# run is supposed to produce would otherwise pass on the previous run's copy of
# it -- which is how the check below first passed against a router that had been
# changed to not write it at all.
rm -f $LOGDIR/rp.log
cline router --config $WDIR/perm.yaml --listen 0.0.0.0:$P2 --log-file $LOGDIR/rp.log &
PP=$!; waitListening $P2
P() { mongosh --port $P2 -u dba -p secret --authenticationDatabase admin --quiet --eval "$1" 2>&1 | tail -1; }
HOTN=$(H 'print(db.getSiblingDB(process.env.TC_DB).tprobe.countDocuments({}))')
chk "permissive returns the fast tier answer" "$HOTN" "$(P 'print(db.getSiblingDB(process.env.TC_DB).tprobe.find({}).itcount())')"
# And says so. This is the only record that a client was handed less than the
# collection holds: permissive answers rather than refusing, the client gets no
# error, and the count it received looks like an answer. Nothing checked that
# the line is written, so a deployment running in this mode could have been
# serving short answers with no trace of it anywhere.
# At WARN, and the level is half the check. This router logs at debug too, so
# grepping the message alone matched a line demoted to Debug just as happily --
# the first version of this passed against a build where the warning had been
# demoted, which is the whole failure it exists to catch.
chk "and says at WARN that it may be short" "true" \
    "$(grep -q 'level=WARN msg="answer may be short"' $LOGDIR/rp.log && echo true || echo false)"
chk "naming the collection and the reason"  "true" \
    "$(grep 'level=WARN msg="answer may be short"' $LOGDIR/rp.log | grep -q "ns=$DB.tprobe" && \
       grep 'level=WARN msg="answer may be short"' $LOGDIR/rp.log | grep -q 'because=' && echo true || echo false)"
kill $PP 2>/dev/null; wait $PP 2>/dev/null
# The control: the same read against the default archive mode is answered in
# full and says nothing, or the check above passes on a router that logs it
# whatever happens.
chk "and the archive mode does not say it"  "false" \
    "$(grep -q 'level=WARN msg="answer may be short"' $LOGDIR/r.log 2>/dev/null && echo true || echo false)"

echo "== a collection nothing tiers is the fast tier's alone =="
# Adoption puts every collection on the archive, because the archive is the
# cluster the application already had, and only the tiered ones are ever filled
# into the new fast tier. tuntier is deliberately absent from feeder.namespaces,
# so it is what one of those left-behind collections looks like.
#
# The point is that all reads agree. A lookup by exact id skips the completeness
# guard, because a point read has no completeness question, and it used to skip
# the tiering question with it: measured, findOne returned an archived document
# from an untiered collection and copied it up, while countDocuments on the same
# collection answered zero. The copy-up was the worse half, writing into a
# collection nothing manages and the feeder will never mirror, so the two tiers
# disagreed about it from then on.
# The collection has to exist on the archive before the router starts, because
# the warning is a startup reading of what each tier holds. Written the other
# way round the check failed for a reason that had nothing to do with the
# product.
H "db.getSiblingDB(process.env.TC_DB).tuntier.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).tuntier.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).tuntier.insertMany([{_id:'p1',name:'a kettle'},{_id:'p2',name:'a toaster'}])" >/dev/null
cline router --config $CFG --log-file $LOGDIR/unt_r.log & UP=$!
for _ in $(seq 1 30); do
  mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
    --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && break
  sleep 1
done
chk "a count sees the fast tier's answer"     "0" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).tuntier.countDocuments({}))")"
chk "and a lookup by _id agrees with it"      "NOTHING" \
    "$(R "const d=db.getSiblingDB(process.env.TC_DB).tuntier.findOne({_id:'p1'}); print(d?d.name:'NOTHING')")"
sleep 2
chk "nothing was copied into it"              "0" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).tuntier.countDocuments({}))")"
chk "and the archive still has it"            "2" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).tuntier.countDocuments({}))")"
# Writes by exact _id took the same shortcut after reads stopped taking it. A
# write that matches nothing is repaired by copying the document up and running
# it again, and that repair never asked whether the collection is tiered. So an
# update of a document the application had deleted from the fast tier brought
# the archive's old copy back and changed it: a deleted cart came back to life.
# MongoDB answers each of these with nothing matched.
chk "an update by _id matches nothing"        "0/0" \
    "$(R "const r=db.getSiblingDB(process.env.TC_DB).tuntier.updateOne({_id:'p2'},{\$set:{name:'changed'}}); print(r.matchedCount+'/'+r.modifiedCount)")"
chk "a delete by _id deletes nothing"         "0" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).tuntier.deleteOne({_id:'p2'}).deletedCount)")"
chk "a findOneAndUpdate by _id finds nothing" "NOTHING" \
    "$(R "const d=db.getSiblingDB(process.env.TC_DB).tuntier.findOneAndUpdate({_id:'p2'},{\$set:{name:'changed'}}); print(d?d.name:'NOTHING')")"
sleep 2
chk "  and none of them copied anything up"   "0" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).tuntier.countDocuments({}))")"
chk "  and the archive's copy is untouched"   "a toaster" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).tuntier.findOne({_id:'p2'}).name)")"
C "db.getSiblingDB(process.env.TC_DB).tuntier.drop()" >/dev/null
kill $UP 2>/dev/null; wait $UP 2>/dev/null
# Correct and silent is the wrong pair: the application sees an empty collection
# where its catalogue used to be, so the router names it at startup.
chk "the router named it at startup"          "true" \
    "$(grep -q 'the archive holds collections the fast tier does not' $LOGDIR/unt_r.log && echo true || echo false)"

echo "== a database nothing tiers is not empty, it is absent =="
# The stranded check above works within a database that already has something
# tiered in it. It used to derive the whole list of databases to compare from
# feeder.namespaces, so a database with nothing tiered was never looked at, and
# that is the worse case rather than a rarer one: every collection in it is
# invisible, and listDatabases and listCollections are answered by the fast tier
# too, so it does not show up as empty, it does not show up.
#
# Found on MongoDB's own sample datasets adopted as an archive. Four collections
# tiered across four databases: startup named eleven stranded collections and
# said nothing at all about five whole databases holding 44,000 documents.
C "db.getSiblingDB(process.env.TC_LOSTDB).catalogue.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_LOSTDB).catalogue.insertMany([{_id:'k1',name:'a kettle'},{_id:'k2',name:'a toaster'}])" >/dev/null
# And a view over it, because an adopted cluster carries the application's views
# as well as its collections and the advice for one cannot be followed for the
# other: a view holds no documents, so tiering it is meaningless and the feeder
# refuses it by name. The warning has its own branch and nothing ran it.
# Measured with a view the archive holds and the fast tier does not: a find
# through the router answered 0 where the archive answers 2, with ok:1, which is
# what the line below has to be there to explain.
C "try{db.getSiblingDB(process.env.TC_LOSTDB).kettles.drop()}catch(e){}" >/dev/null
C "db.getSiblingDB(process.env.TC_LOSTDB).createView('kettles','catalogue',[])" >/dev/null
rm -f $LOGDIR/lost_r.log
cline router --config $CFG --log-file $LOGDIR/lost_r.log & LP=$!
for _ in $(seq 1 30); do
  mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
    --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && break
  sleep 1
done
chk "the application sees the collection empty" "0" \
    "$(R "print(db.getSiblingDB(process.env.TC_LOSTDB).catalogue.countDocuments({}))")"
chk "and the database is not even listed"       "false" \
    "$(R "print(db.adminCommand({listDatabases:1}).databases.some(function(d){return d.name===process.env.TC_LOSTDB}))")"
chk "while the archive still holds it"          "2" \
    "$(C "print(db.getSiblingDB(process.env.TC_LOSTDB).catalogue.countDocuments({}))")"
# Above the kill below, not after it. Put after, this read came back
# ECONNREFUSED and was counted as a failure of the router rather than of where
# it was written.
chk "the view reads empty through the router"   "0" \
    "$(R "print(db.getSiblingDB(process.env.TC_LOSTDB).kettles.countDocuments({}))")"
chk "  while the archive answers it"            "2" \
    "$(C "print(db.getSiblingDB(process.env.TC_LOSTDB).kettles.countDocuments({}))")"
kill $LP 2>/dev/null; wait $LP 2>/dev/null
chk "the router named the stranded collection"  "true" \
    "$(grep -q "$LOSTDB.catalogue" $LOGDIR/lost_r.log && echo true || echo false)"
chk "and named the database as having no trace" "true" \
    "$(grep "no trace of these databases" $LOGDIR/lost_r.log | grep -q "$LOSTDB" && echo true || echo false)"
chk "and the router named the view separately"  "true" \
    "$(grep "the archive holds views the fast tier does not" $LOGDIR/lost_r.log | grep -q "$LOSTDB.kettles" && echo true || echo false)"
chk "  with the advice for a view, not for a collection" "true" \
    "$(grep "the archive holds views the fast tier does not" $LOGDIR/lost_r.log | grep -q "createView" && echo true || echo false)"
C "db.getSiblingDB(process.env.TC_LOSTDB).dropDatabase()" >/dev/null

echo "== the dashboard, which has no authentication of its own =="
# Written down since the dashboard existed, and nothing checked. The page names
# every collection this deployment tiers, how much of each is hot, and the
# traffic against them, and /api/snapshot is the same thing as JSON. The
# difference between binding it to an operator network and to everything is one
# character.
#
# A wildcard bind only. An explicit address is somebody's decision and gets no
# line, because a warning on a deliberate choice is a warning nobody reads.
rm -f $LOGDIR/dashwide_r.log
cline router --config $CFG --log-file $LOGDIR/dashwide_r.log & DWP=$!
for _ in $(seq 1 30); do
  mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
    --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && break
  sleep 1
done
kill $DWP 2>/dev/null; wait $DWP 2>/dev/null
chk "a wildcard bind is named"                         "true" \
    "$(grep -q 'the dashboard is bound to every interface and has no authentication' $LOGDIR/dashwide_r.log && echo true || echo false)"
sed "s|^  dashboard: .*|  dashboard: \"127.0.0.1:$((PDASH+3))\"|" $CFG > $WDIR/cline_dashlocal.yaml
rm -f $LOGDIR/dashlocal_r.log
cline router --config $WDIR/cline_dashlocal.yaml --log-file $LOGDIR/dashlocal_r.log & DLP=$!
for _ in $(seq 1 30); do
  mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
    --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && break
  sleep 1
done
kill $DLP 2>/dev/null; wait $DLP 2>/dev/null
chk "and an address somebody chose is not"             "false" \
    "$(grep -q 'bound to every interface' $LOGDIR/dashlocal_r.log && echo true || echo false)"

echo "== an archive with no record of this deployment mirroring into it =="
# The archive holds the checkpoint, so the archive is what remembers that this
# deployment has ever mirrored into it. A fast tier holding tiered data against
# an archive that has never heard of the feeder is a pair that has not been
# working together, and one of the three ways to be in it is the one nothing
# else catches: cold.uri repointed at a different cluster.
#
# Measured on two archives with a collection of the same name in each: ten
# documents mirrored into the first, then the URI changed to the second. A client
# counted four and read "another environment" out of a collection its own archive
# holds ten real documents in, and the only line in the log was "no completeness
# watermarks recorded", which a fresh deployment prints too.
#
# Reproduced here with a feeder id nothing has checkpointed under, which is the
# same state and disturbs no other suite's bookkeeping.
sed 's|^  id: .*|  id: "nohistory"|' $CFG > $WDIR/cline_nohist.yaml
H "db.getSiblingDB(process.env.TC_DB).tprobe.countDocuments({})" >/dev/null 2>&1
rm -f $LOGDIR/nohist_r.log
cline router --config $WDIR/cline_nohist.yaml --log-file $LOGDIR/nohist_r.log & NP=$!
for _ in $(seq 1 30); do
  mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
    --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && break
  sleep 1
done
kill $NP 2>/dev/null; wait $NP 2>/dev/null
chk "the router says the archive has no record of it"  "true" \
    "$(grep -q 'this archive has no record of mirroring' $LOGDIR/nohist_r.log && echo true || echo false)"
chk "and names the feeder id it looked for"            "true" \
    "$(grep 'this archive has no record of mirroring' $LOGDIR/nohist_r.log | grep -q 'nohistory' && echo true || echo false)"
# And the control that keeps it from being a line on every start: the id the
# suites actually use has a checkpoint, so nothing is said.
rm -f $LOGDIR/hist_r.log
cline router --config $CFG --log-file $LOGDIR/hist_r.log & HP=$!
for _ in $(seq 1 30); do
  mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
    --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && break
  sleep 1
done
kill $HP 2>/dev/null; wait $HP 2>/dev/null
chk "and says nothing when the checkpoint is there"    "false" \
    "$(grep -q 'this archive has no record of mirroring' $LOGDIR/hist_r.log && echo true || echo false)"

echo "== a collection the archive holds more of, that nothing tiers =="
# The stranded report above is the all-or-nothing form: a collection the fast
# tier has never held. It skips one the fast tier has, and having some of a
# collection is not having it.
#
# One config line is the way in. Take a namespace out of feeder.namespaces and
# it stops being tiered, so it becomes the fast tier's alone by definition and
# the archive's copy stops being read. Measured on fifty documents with the fast
# tier holding the most recent ten: tiered, a client counted fifty and read the
# oldest; untiered, it counted ten and the oldest was missing, with nothing said
# anywhere.
PNS=tpartly
H "db.getSiblingDB(process.env.TC_DB).$PNS.drop();
   db.getSiblingDB(process.env.TC_DB).$PNS.insertMany(Array.from({length:3},(_,i)=>({_id:i+41,v:'recent'})))" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$PNS.drop();
   db.getSiblingDB(process.env.TC_DB).$PNS.insertMany(Array.from({length:20},(_,i)=>({_id:i+24,v:'all of it'})))" >/dev/null
rm -f $LOGDIR/partly_r.log
cline router --config $CFG --log-file $LOGDIR/partly_r.log & PP=$!
for _ in $(seq 1 30); do
  mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
    --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && break
  sleep 1
done
# Nothing tiers it, so the fast tier's three are the whole of what a client sees.
chk "a client sees the fast tier's part alone"         "3" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$PNS.countDocuments({}))")"
chk "while the archive holds twenty"                   "20" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).$PNS.countDocuments({}))")"
kill $PP 2>/dev/null; wait $PP 2>/dev/null
chk "the router named it at startup"                   "true" \
    "$(grep -q 'the archive holds more of these collections than the fast tier' $LOGDIR/partly_r.log && echo true || echo false)"
# The log line caps its list at twenty names, deliberately, so this cannot grep
# for its own collection there: on a box with a long history behind it the line
# named 20 and said "and 269 more", and this collection was in the 269. It
# failed as a product defect and was a check asserting more than the warning
# promises. What the warning does promise is the format, and what promises the
# collection itself is `cline preflight`, which lists them all for exactly this
# reason.
chk "with both counts, so the size of it is visible"   "true" \
    "$(grep 'holds more of these collections' $LOGDIR/partly_r.log | grep -qE '\([0-9]+ of [0-9]+\)' && echo true || echo false)"
chk "and preflight names this one, not the first few"  "true" \
    "$(cline preflight --config $CFG --count-for 5s 2>&1 | grep -q "$DB.$PNS (3 of 20)" && echo true || echo false)"
H "db.getSiblingDB(process.env.TC_DB).$PNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$PNS.drop()" >/dev/null

echo "== a collection whose name has a dot in it =="
# Legal, ordinary, and untried until now. Every namespace split in this codebase
# cuts on the *first* dot, which is what makes "shop.tns.dotted" the collection
# "tns.dotted" in the database "shop" rather than something in a database called
# "shop.tns". One split cutting the other way would send the read somewhere that
# does not exist, and nothing would have noticed.
DNS='tns.dotted'
H "db.getSiblingDB(process.env.TC_DB).getCollection('$DNS').drop();
   db.getSiblingDB(process.env.TC_DB).getCollection('$DNS').insertMany([{_id:1,v:'hot'},{_id:2,v:'hot'}])" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).getCollection('$DNS').drop();
   db.getSiblingDB(process.env.TC_DB).getCollection('$DNS').insertMany([{_id:1,v:'hot'},{_id:2,v:'hot'},{_id:3,v:'archive only'}])" >/dev/null
rm -f $LOGDIR/dotted_r.log
cline router --config $CFG --log-file $LOGDIR/dotted_r.log & DP=$!
for _ in $(seq 1 30); do
  mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
    --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && break
  sleep 1
done
chk "the fast tier holds two of them"                  "2" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).getCollection('$DNS').countDocuments({}))")"
chk "and the read reaches the archive's third"         "3" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).getCollection('$DNS').countDocuments({}))")"
chk "by _id, the one only the archive holds"           "archive only" \
    "$(R "const d=db.getSiblingDB(process.env.TC_DB).getCollection('$DNS').findOne({_id:3}); print(d?d.v:'MISSING')")"
kill $DP 2>/dev/null; wait $DP 2>/dev/null
H "db.getSiblingDB(process.env.TC_DB).getCollection('$DNS').drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).getCollection('$DNS').drop()" >/dev/null

echo "== a tiered collection the archive does not have =="
# The stranded case the other way round, and it costs more than an empty
# catalogue. A tiered namespace the fast tier cannot claim is complete is read
# from the archive whatever the fast tier holds, because the archive being the
# superset is what makes that right. Take its collection away and the read is
# answered from nothing: the documents are on the fast tier, present and
# unreachable, and the reply is ok.
#
# Measured on thirty mirrored documents with the archive's copy dropped out of
# band: fast tier 30, archive 0, client told 0, and nothing said anywhere. An
# eviction sweep over the same namespace evicted nothing, so the fast tier's
# copy is not at further risk while this stands, which is the only good news in
# it.
H "db.getSiblingDB(process.env.TC_DB).tlostarch.drop();
   db.getSiblingDB(process.env.TC_DB).tlostarch.insertMany([{_id:1,v:'a'},{_id:2,v:'b'},{_id:3,v:'c'}])" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).tlostarch.drop()" >/dev/null
rm -f $LOGDIR/lostarch_r.log
cline router --config $CFG --log-file $LOGDIR/lostarch_r.log & AP=$!
for _ in $(seq 1 30); do
  mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
    --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && break
  sleep 1
done
chk "the fast tier holds three"                 "3" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).tlostarch.countDocuments({}))")"
chk "the archive holds none"                    "0" \
    "$(C "print(db.getSiblingDB(process.env.TC_DB).tlostarch.countDocuments({}))")"
chk "and the client is told none of them"       "0" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).tlostarch.countDocuments({}))")"
kill $AP 2>/dev/null; wait $AP 2>/dev/null
# Which is why it has to be said. Correct and silent is the wrong pair again.
chk "the router named it at startup"            "true" \
    "$(grep -q 'the fast tier holds tiered collections the archive does not' $LOGDIR/lostarch_r.log && echo true || echo false)"
chk "and named the collection"                  "true" \
    "$(grep 'the fast tier holds tiered collections the archive does not' $LOGDIR/lostarch_r.log | grep -q "$DB.tlostarch" && echo true || echo false)"
H "db.getSiblingDB(process.env.TC_DB).tlostarch.drop()" >/dev/null

echo "== another deployment's bookkeeping, with one of MongoDB's own beside it =="
# The exclusion above is for another Thermocline's bookkeeping database, which
# must not be reported as an application's data: the advice that follows is to
# tier it, and following it would mean tiering somebody's checkpoints.
#
# It is recognised by content, and the test was every collection in the
# database being one this system writes. MongoDB's own collections are not, so
# one of them appearing was enough to lose the exclusion. Profiling is all it
# takes: system.profile is created the moment it is switched on, and the router
# then names another deployment's checkpoints, watermarks and residency as
# stranded application data. The same loop skips system collections four lines
# further down, which is what makes this an inconsistency rather than a
# judgement call.
BKDB=${TC_LOSTDB}bk
C "db.getSiblingDB('$BKDB').dropDatabase()" >/dev/null
C "db.getSiblingDB('$BKDB').checkpoints.insertOne({_id:'other'});
   db.getSiblingDB('$BKDB').watermarks.insertOne({_id:'other.ns'});
   db.getSiblingDB('$BKDB').residency.insertOne({_id:'other.ns|1'})" >/dev/null
rm -f $LOGDIR/bk_r.log
cline router --config $CFG --log-file $LOGDIR/bk_r.log & BKP=$!
for _ in $(seq 1 30); do
  mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
    --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && break
  sleep 1
done
kill $BKP 2>/dev/null; wait $BKP 2>/dev/null
chk "plain bookkeeping is left alone"           "false" \
    "$(grep -q "$BKDB" $LOGDIR/bk_r.log && echo true || echo false)"
# Profiling on, which is the whole difference.
C "db.getSiblingDB('$BKDB').setProfilingLevel(2)" >/dev/null
chk "system.profile is there now"               "true" \
    "$(C "print(db.getSiblingDB('$BKDB').getCollectionNames().indexOf('system.profile') >= 0)")"
rm -f $LOGDIR/bk2_r.log
cline router --config $CFG --log-file $LOGDIR/bk2_r.log & BKQ=$!
for _ in $(seq 1 30); do
  mongosh --port $PORT -u dba -p secret --authenticationDatabase admin --quiet \
    --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && break
  sleep 1
done
kill $BKQ 2>/dev/null; wait $BKQ 2>/dev/null
chk "and it is still left alone once profiled"  "false" \
    "$(grep -q "$BKDB" $LOGDIR/bk2_r.log && echo true || echo false)"
C "db.getSiblingDB('$BKDB').setProfilingLevel(0)" >/dev/null
C "db.getSiblingDB('$BKDB').dropDatabase()" >/dev/null

echo "== accounts and roles the fast tier does not have =="
# The router authenticates clients against the FAST tier, and that replica set
# was new at adoption: its accounts were created by hand and come from nowhere
# else. An account the archive has and the fast tier does not cannot log in, and
# what the application sees is an ordinary authentication failure naming
# nothing.
#
# This is also the check docs/operations.md now sends an operator to after
# restoring a backup, because accounts are the one thing on the fast tier that
# nothing rebuilds: collection options and indexes come back from the archive,
# the key registry from `cline keys --rebuild`, the documents from warming.
# Nothing covered the warning at all -- removing it outright left every test in
# the repository passing.
C "db.getSiblingDB('admin').dropUser('tcrestore')" >/dev/null 2>&1
C "db.getSiblingDB('admin').dropRole('tcrestorerole')" >/dev/null 2>&1
C "db.getSiblingDB('admin').createRole({role:'tcrestorerole', privileges:[], roles:[]})" >/dev/null 2>&1
C "db.getSiblingDB('admin').createUser({user:'tcrestore', pwd:'tcrestore', roles:[{role:'read', db:process.env.TC_DB}]})" >/dev/null 2>&1
rm -f $LOGDIR/acct_r.log
cline router --config $CFG --log-file $LOGDIR/acct_r.log & ARP=$!
for _ in $(seq 1 30); do routerUp && break; sleep 1; done
kill $ARP 2>/dev/null; wait $ARP 2>/dev/null
chk "the router names the account by name"      "true" \
    "$(grep -q 'tcrestore@admin' $LOGDIR/acct_r.log && echo true || echo false)"
chk "and says the application sees a login failure" "true" \
    "$(grep -q 'accounts the fast tier does not' $LOGDIR/acct_r.log && echo true || echo false)"
chk "the role is named too"                     "true" \
    "$(grep -q 'tcrestorerole' $LOGDIR/acct_r.log && echo true || echo false)"
# And preflight says the same without starting anything, which is what the
# restore procedure asks for.
chk "preflight reports it without a router"     "true" \
    "$(cline preflight --config $CFG 2>&1 | grep -q 'tcrestore@admin' && echo true || echo false)"
C "db.getSiblingDB('admin').dropUser('tcrestore')" >/dev/null 2>&1
C "db.getSiblingDB('admin').dropRole('tcrestorerole')" >/dev/null 2>&1
# Quiet once the tiers agree again, or the warning is noise on every start.
rm -f $LOGDIR/acct2_r.log
cline router --config $CFG --log-file $LOGDIR/acct2_r.log & ARQ=$!
for _ in $(seq 1 30); do routerUp && break; sleep 1; done
kill $ARQ 2>/dev/null; wait $ARQ 2>/dev/null
chk "and says nothing about it once it is gone" "false" \
    "$(grep -q 'tcrestore' $LOGDIR/acct2_r.log && echo true || echo false)"

echo "== a read preference on cold.uri, which does not do what it looks like =="
# The natural thing to reach for when adopting a large cluster: during the
# adoption most reads fall through to the archive, which is the production
# cluster being relieved, so sending them to its secondaries looks obvious.
#
# It is ignored, because archive reads are issued as commands and the driver
# runs a command against the primary whatever the client's preference says.
# Measured with secondaryPreferred on cold.uri: the fallback read was served by
# the archive's primary anyway. Keeping it ignored is deliberate, because the
# freshness barrier waits for mirroring to reach the archive's primary. Being
# silent about it was not.
sed 's|\(uri: "mongodb://[^"]*rsCold[^"]*\)"|\1\&readPreference=secondaryPreferred"|' $CFG > $WDIR/coldpref.yaml
chk "the derived config asks for secondaries"      "1" \
    "$(grep -c 'readPreference=secondaryPreferred' $WDIR/coldpref.yaml)"
rm -f $LOGDIR/coldpref.log
cline router --config $WDIR/coldpref.yaml --log-file $LOGDIR/coldpref.log & CP=$!
for _ in $(seq 1 30); do grep -q "router listening" $LOGDIR/coldpref.log 2>/dev/null && break; sleep 1; done
kill $CP 2>/dev/null; wait $CP 2>/dev/null
chk "the router says it is ignored"                "true" \
    "$(grep -q 'read preference on cold.uri is ignored' $LOGDIR/coldpref.log && echo true || echo false)"
chk "and says a secondary could miss a write"      "true" \
    "$(grep -q 'miss a write that has already been acknowledged' $LOGDIR/coldpref.log && echo true || echo false)"
# And it must not say it about an ordinary config, or it becomes noise.
rm -f $LOGDIR/coldplain.log
cline router --config $CFG --log-file $LOGDIR/coldplain.log & CQ=$!
for _ in $(seq 1 30); do grep -q "router listening" $LOGDIR/coldplain.log 2>/dev/null && break; sleep 1; done
kill $CQ 2>/dev/null; wait $CQ 2>/dev/null
chk "and stays quiet when nothing asks for it"     "0" \
    "$(grep -c 'read preference on cold.uri' $LOGDIR/coldplain.log || true)"


echo "== a tiered collection the fast tier does not hold is still in the catalog =="
# listCollections is answered by the fast tier. For a tiered collection that is
# a partial view: the fast tier holds the recent part, the archive holds the
# rest, and a read is answered from whichever has the documents. The catalog is
# not merged that way, so a tiered collection with no copy on the fast tier is
# reported as not existing, while reads of it work perfectly.
#
# That is not an exotic state, it is what an adoption starts in. Found on the
# pilot: sample_supplies.sales answered countDocuments 5000 and findOne
# correctly while "show collections" came back empty. Anything that finds its
# work by asking what exists finds nothing, and it reads as data loss.
CATNS=tcatalog
H "db.getSiblingDB(process.env.TC_DB).$CATNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$CATNS.drop()" >/dev/null
cline router --config $CFG >/dev/null 2>&1 & CATR=$!
for _ in $(seq 1 30); do routerUp && break; sleep 1; done
# In the archive only, which is where an unwarmed tiered collection lives.
C "db.getSiblingDB(process.env.TC_DB).$CATNS.insertMany([{_id:1,n:'a'},{_id:2,n:'b'},{_id:3,n:'c'}])" >/dev/null
chk "the fast tier does not have it"               "false" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().indexOf('$CATNS') >= 0)")"
# The control. Without this a listing check passes on a router that cannot read
# it either, and says nothing about the catalog.
chk "the router reads it anyway"                   "3" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$CATNS.countDocuments({}))")"
chk "and names it in the catalog"                  "true" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().indexOf('$CATNS') >= 0)")"
chk "with a filter on the name too"                "1" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).runCommand({listCollections:1,filter:{name:'$CATNS'}}).cursor.firstBatch.length)")"
chk "and under nameOnly"                           "1" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).runCommand({listCollections:1,nameOnly:true,filter:{name:'$CATNS'}}).cursor.firstBatch.length)")"
chk "it is not listed twice once both tiers have it" "1" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).runCommand({listCollections:1,filter:{name:'tprobe'}}).cursor.firstBatch.length)")"

# Seeing the gap is also what repairs it: the router makes the collection on the
# fast tier with the archive's options and indexes, which is what lets it be
# asked for its stats. Bounded well past the indexer's own retry interval.
for _ in $(seq 1 40); do
  [ "$(H "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().indexOf('$CATNS') >= 0)")" = "true" ] && break
  R "db.getSiblingDB(process.env.TC_DB).getCollectionNames()" >/dev/null 2>&1
  sleep 3
done
chk "the fast tier ends up with the collection"    "true" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().indexOf('$CATNS') >= 0)")"
chk "so stats answers, and for the whole thing"    "3" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$CATNS.stats().count)")"

echo "== the commands that describe a collection, not the ones that read it =="
# Reads of a tiered collection the fast tier has never held work, because they
# fall through to the archive. The commands that ask *about* the collection go to
# the fast tier alone, and it answers that the collection does not exist.
#
# Measured before this, with the router running throughout and nothing having
# listed the catalog: countDocuments 6, find 6, distinct 6, and then
# db.coll.stats() "Unable to retrieve storageStats in $collStats",
# getIndexes() "ns does not exist", validate() "does not exist to validate",
# collMod "ns does not exist". The collStats *command* answered, because mongod
# is lenient about that one form and replies with a count of nought, which this
# router then corrects. So two spellings of one question and the one an operator
# types by hand was the one that failed.
#
# Its own collection, because a catalog listing is what used to repair this and
# the section above has just done one.
CAT2=tcatalog2
H "db.getSiblingDB(process.env.TC_DB).$CAT2.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$CAT2.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).createCollection('$CAT2',{collation:{locale:'en',strength:2}});
   db.getSiblingDB(process.env.TC_DB).$CAT2.createIndex({n:1});
   db.getSiblingDB(process.env.TC_DB).$CAT2.insertMany([{_id:1,n:'a'},{_id:2,n:'b'},{_id:3,n:'c'}])" >/dev/null
chk "the fast tier does not have it"               "false" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().indexOf('$CAT2') >= 0)")"
# The control again: a check that it describes the collection says nothing if the
# router cannot read it either.
chk "the router reads it"                          "3" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).$CAT2.countDocuments({}))")"
chk "getIndexes answers rather than denying it"    "_id_" \
    "$(R "try{print(db.getSiblingDB(process.env.TC_DB).$CAT2.getIndexes().map(function (i) { return i.name })[0])}catch(e){print('ERROR '+e.message.substring(0,40))}")"
chk "db.coll.stats() answers, for the whole thing" "3" \
    "$(R "try{print(db.getSiblingDB(process.env.TC_DB).$CAT2.stats().count)}catch(e){print('ERROR '+e.message.substring(0,40))}")"
chk "validate runs"                                "true" \
    "$(R "try{print(db.getSiblingDB(process.env.TC_DB).$CAT2.validate().ok === 1)}catch(e){print('ERROR '+e.message.substring(0,40))}")"
chk "collMod runs"                                 "1" \
    "$(R "try{print(db.getSiblingDB(process.env.TC_DB).runCommand({collMod:'$CAT2',validationLevel:'off'}).ok)}catch(e){print('ERROR '+e.message.substring(0,40))}")"
# Asking is what repairs it, and the repair is the archive's collection rather
# than a bare one: the collation decides which documents match and cannot be
# added afterwards, and the indexes are what the application's queries use.
chk "the fast tier has the archive's collation"    "en/2" \
    "$(H "const o=db.getSiblingDB(process.env.TC_DB).getCollectionInfos({name:'$CAT2'})[0];
          print(o&&o.options&&o.options.collation?o.options.collation.locale+'/'+o.options.collation.strength:'NONE')")"
for _ in $(seq 1 40); do
  [ "$(H "print(db.getSiblingDB(process.env.TC_DB).$CAT2.getIndexes().length)")" = "2" ] && break
  sleep 1
done
chk "and the archive's indexes, once built"        "_id_,n_1" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).$CAT2.getIndexes().map(function (i) { return i.name }).sort().join(','))")"
H "db.getSiblingDB(process.env.TC_DB).$CAT2.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$CAT2.drop()" >/dev/null

# The repair was made before anybody was asked, so a client that had not
# authenticated could name any collection in a managed database and have the
# router create it on the fast tier, and each new name cost a listing of the
# archive and an entry kept for ever. It is made only for a client the fast
# tier lets read the collection.
# The same collection as above: a name feeder.namespaces does not list is
# never repaired for anybody, and the check below would then prove nothing.
CAT3=$CAT2
H "db.getSiblingDB(process.env.TC_DB).$CAT3.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$CAT3.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$CAT3.insertMany([{_id:1},{_id:2}])" >/dev/null
chk "a client with no login is refused getIndexes" "ERROR" \
    "$(mongosh --port $PORT --quiet --eval "try{db.getSiblingDB(process.env.TC_DB).$CAT3.getIndexes();print('OK')}catch(e){print('ERROR')}" 2>&1 | tail -1)"
chk "and the fast tier was not given the collection" "false" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().indexOf('$CAT3') >= 0)")"
chk "while a client that may read it gets it"      "_id_" \
    "$(R "try{print(db.getSiblingDB(process.env.TC_DB).$CAT3.getIndexes().map(function (i) { return i.name })[0])}catch(e){print('ERROR '+e.message.substring(0,40))}")"
H "db.getSiblingDB(process.env.TC_DB).$CAT3.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$CAT3.drop()" >/dev/null

echo "== and a database the fast tier has no trace of =="
# The same gap one level up, and it reads worse. A database whose tiered
# collections are all in the archive is not in listDatabases at all, so it does
# not show up as empty, it does not show up; and "use" it and the collections
# and the documents are all there.
H "db.getSiblingDB(process.env.TC_DB3).dropDatabase()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB3).tcatdb.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB3).tcatdb.insertMany([{_id:1},{_id:2}])" >/dev/null
chk "the fast tier has no trace of the database"   "false" \
    "$(H "print(db.adminCommand({listDatabases:1,nameOnly:true}).databases.some(function (d) { return d.name === process.env.TC_DB3 }))")"
chk "the router reads it anyway"                   "2" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB3).tcatdb.countDocuments({}))")"
chk "and names it in listDatabases"                "true" \
    "$(R "print(db.adminCommand({listDatabases:1}).databases.some(function (d) { return d.name === process.env.TC_DB3 }))")"
chk "under nameOnly as well"                       "true" \
    "$(R "print(db.adminCommand({listDatabases:1,nameOnly:true}).databases.some(function (d) { return d.name === process.env.TC_DB3 }))")"
chk "and it reports no size on the fast tier"      "0" \
    "$(R "print(Number(db.adminCommand({listDatabases:1}).databases.filter(function (d) { return d.name === process.env.TC_DB3 })[0].sizeOnDisk))")"
# The fast tier holds the bookkeeping database itself, so it is in the list
# either way. What must not happen is the merge adding the archive's copy on top
# of it, which would show the operator two of them.
chk "the bookkeeping database is listed once"      "1" \
    "$(R "print(db.adminCommand({listDatabases:1}).databases.filter(function (d) { return d.name === process.env.TC_META }).length)")"
chk "and it is not listed twice"                   "1" \
    "$(R "print(db.adminCommand({listDatabases:1}).databases.filter(function (d) { return d.name === process.env.TC_DB }).length)")"

# Dropping the whole database has to withdraw every claim in it. The feeder does
# that for a single collection, because the drop event names one. dropDatabase
# names none, so every claim in the database used to stand exactly as it was:
# the router went on answering bounded reads from a fast tier holding nothing
# and returning empty, while the archive still held the documents.
H "db.getSiblingDB(process.env.TC_DB3).dropDatabase()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB3).tcatdb.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB3).tcatdb.insertMany([{_id:1},{_id:2},{_id:3}])" >/dev/null
H "db.getSiblingDB(process.env.TC_DB3).tcatdb.insertMany([{_id:1},{_id:2},{_id:3}])" >/dev/null
cline watermark --config $CFG --ns $DB3.tcatdb --complete-all >/dev/null
chk "the claim covers all of it"                   "3"     "$(R "print(db.getSiblingDB(process.env.TC_DB3).tcatdb.countDocuments({}))")"
R "db.getSiblingDB(process.env.TC_DB3).dropDatabase()" >/dev/null
# The feeder sees the event and withdraws; give it the time it needs rather than
# a fixed sleep, since what is being tested is that it happens at all.
for _ in $(seq 1 40); do
  cline watermark --config $CFG --ns $DB3.tcatdb 2>&1 | grep -q 'claims nothing' && break
  sleep 0.5
done
chk "the archive still holds them after the drop"  "3"     "$(C "print(db.getSiblingDB(process.env.TC_DB3).tcatdb.countDocuments({_tcDeletedAt:{\$exists:false}}))")"
chk "and the router reads them rather than none"   "3"     "$(R "print(db.getSiblingDB(process.env.TC_DB3).tcatdb.countDocuments({}))")"
C "db.getSiblingDB(process.env.TC_DB3).tcatdb.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB3).tcatdb.insertMany([{_id:1},{_id:2}])" >/dev/null

# A view is a different case again and must stay out. It holds no documents, the
# feeder refuses to tier one, and a read of it goes to the fast tier and finds
# nothing, so listing it would be the same lie. With no namespaces configured
# everything is tiered, and a view would otherwise be listed and then handed to
# the indexer to be built as a collection.
H "db.getSiblingDB(process.env.TC_DB).${CATNS}_view.drop()" >/dev/null 2>&1
C "db.getSiblingDB(process.env.TC_DB).${CATNS}_view.drop()" >/dev/null 2>&1
C "db.getSiblingDB(process.env.TC_DB).createView('${CATNS}_view', '$CATNS', [])" >/dev/null 2>&1
chk "a view the fast tier does not have is not listed" "false" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().indexOf('${CATNS}_view') >= 0)")"
# With namespaces configured that follows from the view not being one of them,
# so it is asked again with none configured, which means every namespace is
# tiered and the view is no longer excluded by name. That is the config where a
# view would otherwise be listed and then handed to the indexer to be built as
# a collection.
awk '/^  namespaces:/{skip=1; next} skip && /^    (-|#)/{next} {skip=0; print}' $CFG > $WDIR/router_all.yaml
chk "the derived config tiers everything"          "0" \
    "$(grep -c '^  namespaces:' $WDIR/router_all.yaml)"
kill $CATR 2>/dev/null; wait $CATR 2>/dev/null
cline router --config $WDIR/router_all.yaml >/dev/null 2>&1 & CATR2=$!
for _ in $(seq 1 30); do routerUp && break; sleep 1; done
chk "the collection is still named"                "true" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().indexOf('$CATNS') >= 0)")"
chk "and the view is still not"                    "false" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().indexOf('${CATNS}_view') >= 0)")"
chk "and nothing built the view as a collection"   "false" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().indexOf('${CATNS}_view') >= 0)")"
kill $CATR2 2>/dev/null; wait $CATR2 2>/dev/null
cline router --config $CFG >/dev/null 2>&1 & CATR=$!
for _ in $(seq 1 30); do routerUp && break; sleep 1; done
C "db.getSiblingDB(process.env.TC_DB).${CATNS}_view.drop()" >/dev/null 2>&1
# On the fast tier too. A binary without the guard builds the view there as a
# real collection, and left behind it fails this section on the next run for a
# reason that has nothing to do with that run.
H "db.getSiblingDB(process.env.TC_DB).${CATNS}_view.drop()" >/dev/null 2>&1

# An untiered collection the archive holds is a different case and must stay
# out. Reads of it go to the fast tier and come back empty, so listing it would
# be the lie this section removes.
C "db.getSiblingDB(process.env.TC_LOSTDB).notiering.insertOne({_id:1})" >/dev/null
chk "an untiered archive collection is not listed" "false" \
    "$(R "print(db.getSiblingDB(process.env.TC_LOSTDB).getCollectionNames().indexOf('notiering') >= 0)")"
# And the collections this router makes for itself, which are the application's
# database's only by necessity: a tiered $out is assembled in one and renamed
# over its target, and a rename cannot cross databases. A client that
# enumerates collections and acts on what it finds would act on that, and after
# a router died mid-aggregation it would go on doing so.
SCRATCHNS="tmp.thermocline.out.$(( $(date +%s) * 1000000000 ))"
H "db.getSiblingDB(process.env.TC_DB).getCollection('$SCRATCHNS').insertOne({v:1})" >/dev/null
chk "the fast tier does list the scratch collection" "1" \
    "$(H "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().filter(n=>n.startsWith('tmp.thermocline')).length)")"
chk "and the router does not"                        "0" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().filter(n=>n.startsWith('tmp.thermocline')).length)")"
chk "while still listing the real ones"              "true" \
    "$(R "print(db.getSiblingDB(process.env.TC_DB).getCollectionNames().length > 0)")"
# And a listing long enough to page. Only the first batch is filtered where the
# archive's half is added to it, so the batches after it used to come straight
# from the fast tier: measured with batchSize 1, one scratch collection appeared
# in a later batch of a listing whose first batch was clean.
# One explicit session for the listing and its getMores. A getMore sent through
# runCommand is not tied to its cursor the way a driver's cursor is, so each
# took whatever implicit session mongosh's pool handed out, and on 2026-10-13
# under four workers mongod refused one: "Cursor session id ... is not the same
# as the operation context's session id", two lsids with one user digest.
chk "and not in a later batch of a paged listing"    "0" \
    "$(R "const d=db.getMongo().startSession().getDatabase(process.env.TC_DB);
          let r=d.runCommand({listCollections:1,nameOnly:true,cursor:{batchSize:1}});
          let names=r.cursor.firstBatch.map(x=>x.name); let id=r.cursor.id, n=0;
          while (String(id) !== '0' && n < 400) {
            const g=d.runCommand({getMore:id, collection:'\$cmd.listCollections', batchSize:1});
            if (g.ok !== 1) break;
            names=names.concat(g.cursor.nextBatch.map(x=>x.name)); id=g.cursor.id; n++;
          }
          print(names.filter(x=>x.startsWith('tmp.thermocline')).length)")"
H "db.getSiblingDB(process.env.TC_DB).getCollection('$SCRATCHNS').drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_LOSTDB).notiering.drop()" >/dev/null
kill $CATR 2>/dev/null; wait $CATR 2>/dev/null
H "db.getSiblingDB(process.env.TC_DB).$CATNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB3).tcatdb.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$CATNS.drop()" >/dev/null

echo "== the claim is the field, not the row =="
# "No completeness watermarks recorded" is the first thing an operator reads
# when the router starts refusing range queries, and it used to be a count of
# rows in that collection rather than of claims.
#
# Mark.Claimed came from the row existing at all, so a row carrying nothing but
# its _id read as complete from the zero time: the most permissive claim this
# system can hold, every range query on that namespace answered from the fast
# tier alone however far back it reaches. Measured through `cline watermark` on
# such a row before the fix: "complete for all of history". Nothing here writes
# one, which is why it was never seen and exactly why it was worth closing: an
# $unset makes one, so does a hand-edited row, a backup restored from an older
# schema, or the next feature to $set some other field here with upsert:true.
#
# Last in this file and restored afterwards, because it empties the collection
# every other section depends on.
WMSAVE=$(C 'print(JSON.stringify(db.getSiblingDB(process.env.TC_META).watermarks.find().toArray()))')
wmArm() {
  pkill -f "config $CFG --log-file $LOGDIR/wm_r.log" 2>/dev/null
  sleep 1
  rm -f $LOGDIR/wm_r.log
  cline router --config $CFG --listen 0.0.0.0:$PALT --log-file $LOGDIR/wm_r.log &
  WMR=$!
  for _ in $(seq 1 30); do
    mongosh --port $PALT -u dba -p secret --authenticationDatabase admin --quiet \
      --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && break
    sleep 1
  done
  sleep 1
  local got
  got=$(grep -c 'no completeness watermarks recorded' $LOGDIR/wm_r.log 2>/dev/null | tail -1)
  kill $WMR 2>/dev/null; wait $WMR 2>/dev/null
  chk "$1" "$2" "$got"
}
C 'db.getSiblingDB(process.env.TC_META).watermarks.deleteMany({})' >/dev/null
wmArm "nothing recorded is named at startup" "1"
C 'db.getSiblingDB(process.env.TC_META).watermarks.insertOne({_id:process.env.TC_DB+".tprobe"})' >/dev/null
wmArm "and so is a row that is not a claim"  "1"
chk "which claims nothing rather than everything" "true" \
    "$(cline watermark --config $CFG --ns $DB.tprobe 2>&1 | grep -qc 'claims nothing' && echo true || echo false)"
C 'db.getSiblingDB(process.env.TC_META).watermarks.deleteMany({}); db.getSiblingDB(process.env.TC_META).watermarks.insertOne({_id:process.env.TC_DB+".tprobe", completeFrom:new Date(0)})' >/dev/null
wmArm "a real claim is quiet"                "0"
chk "and that one reads as a claim from its date" "true" \
    "$(cline watermark --config $CFG --ns $DB.tprobe 2>&1 | grep -qc 'newer than 1970-01-01' && echo true || echo false)"
C "db.getSiblingDB(process.env.TC_META).watermarks.deleteMany({}); const s=$WMSAVE; if (s.length) db.getSiblingDB(process.env.TC_META).watermarks.insertMany(s.map(function(r){ if (r.completeFrom) r.completeFrom=new Date(r.completeFrom); if (r.updatedAt) r.updatedAt=new Date(r.updatedAt); return r; }))" >/dev/null

echo "== the archive's copy of a tiered collection, capped out of band =="
# The feeder refuses to start against this and testtypes.sh checks that. What a
# router already running says is a different question, and what it used to say
# was that the two tiers differ in an option, with the action "make the two
# copies the same, or know why they differ". Making them the same here means
# capping the fast tier as well.
#
# Measured on eighty mirrored documents with convertToCapped run straight at the
# archive: sixteen survived it, an insert afterwards rolled another away, and
# mirroring never errored. That one line was the whole of what an operator saw.
CNS=trcapped
H "db.getSiblingDB(process.env.TC_DB).$CNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$CNS.drop()" >/dev/null
H "db.getSiblingDB(process.env.TC_DB).$CNS.insertOne({_id:1,pad:'x'.repeat(200)})" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$CNS.insertOne({_id:1,pad:'x'.repeat(200)})" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).runCommand({convertToCapped:'$CNS', size:4096})" >/dev/null
rm -f $LOGDIR/rcap.log
cline router --config $CFG --listen 0.0.0.0:$P2 --log-file $LOGDIR/rcap.log & RCP=$!
for _ in $(seq 1 30); do
  mongosh --port $P2 -u dba -p secret --authenticationDatabase admin --quiet \
    --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1 && break
  sleep 1
done
chk "the router came up for this fixture"              "1" \
    "$(mongosh --port $P2 -u dba -p secret --authenticationDatabase admin --quiet --eval 'print(db.adminCommand({ping:1}).ok)' 2>&1 | tail -1)"
chk "it says the archive's copy is capped"             "true" \
    "$(grep -q "the archive's copy of a tiered collection is capped" $LOGDIR/rcap.log && echo true || echo false)"
# The words are the point of this one. A capped archive is the history being
# thrown away, not a disagreement about an option, and the remedy must not be
# the one that caps the fast tier too.
chk "naming what it costs"                             "true" \
    "$(grep -q "removes its own oldest documents as it fills" $LOGDIR/rcap.log && echo true || echo false)"
chk "and saying what not to do"                        "true" \
    "$(grep -q "making the fast tier capped as well" $LOGDIR/rcap.log && echo true || echo false)"
chk "and it is not reported as an option to match"     "0" \
    "$(grep -c "option=capped" $LOGDIR/rcap.log)"
kill $RCP 2>/dev/null; wait $RCP 2>/dev/null
H "db.getSiblingDB(process.env.TC_DB).$CNS.drop()" >/dev/null
C "db.getSiblingDB(process.env.TC_DB).$CNS.drop()" >/dev/null

kill $FP 2>/dev/null; wait $FP 2>/dev/null
echo
echo "================================"
echo "PASS $PASS   FAIL $FAIL"
[ $FAIL -gt 0 ] && printf 'failed: %s\n' "${FAILED[*]}"
exit $FAIL
