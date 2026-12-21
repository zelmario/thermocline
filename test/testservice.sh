#!/bin/bash
# The units, run rather than read.
#
# This one runs on the HOST and drives systemd inside node0, which is a real
# systemd 239 and therefore a real check of what these files say.
#
#   bash test/testservice.sh
#
# packaging/systemd/ ships a unit for each component, and a unit file is exactly
# the kind of thing that reads correctly and does nothing:
# [[thermocline-alerts-proved]] is eleven Prometheus rules written down and
# never fired, found by asking what else had only ever been written. These have
# four claims in them worth checking, and none of them is about YAML:
#
#   - three are daemons and the warmer is not, so the warmer is oneshot plus a
#     timer and must not come back by itself;
#   - Restart=always on the feeder is what makes a standby, which rests on the
#     lease refusing the second one;
#   - the router refuses to start without the archive, so its restart loop is
#     the outage procedure;
#   - ProtectSystem=strict makes / read-only, so a daemon told to log to a file
#     cannot write it unless ReadWritePaths says so.
#
# The last one is the reason this suite exists rather than a paragraph. Nothing
# about that failure is visible in the file.
NODE=${NODE:-thermocline-zelmar-node0}
DB=${DB:-shopSvc}
META=_thermocline_svc
HOT='mongodb://dba:secret@172.24.0.5:27017,172.24.0.6:27017,172.24.0.7:27017/?replicaSet=rsHot&authSource=admin'
COLD='mongodb://dba:secret@172.24.0.2:27017,172.24.0.3:27017,172.24.0.4:27017/?replicaSet=rsCold&authSource=admin'
ROUTER='mongodb://dba:secret@127.0.0.1:27640/?authSource=admin'
PASS=0; FAIL=0; declare -a FAILED
chk() {
  if [ "$2" = "$3" ]; then PASS=$((PASS+1)); printf '  PASS  %-56s %s\n' "$1" "$3"
  else FAIL=$((FAIL+1)); FAILED+=("$1"); printf '  FAIL  %-56s got=%s want=%s\n' "$1" "$3" "$2"; fi
}
N() { docker exec "$NODE" bash -c "$1"; }
# ND is N in the background. It is here because a section below needed it and
# borrowed the name from a sibling suite that has one: bash reports an unknown
# command on stderr and carries on, so the probe never started and three checks
# read as the product failing. A helper that exists in the file next door is not
# a helper this file has.
ND() { docker exec -d "$NODE" bash -c "$1"; }
H() { docker exec "$NODE" mongosh "$HOT" --quiet --eval "$1" 2>&1 | tail -1; }
C() { docker exec "$NODE" mongosh "$COLD" --quiet --eval "$1" 2>&1 | tail -1; }
R() { docker exec "$NODE" mongosh "$ROUTER" --quiet --eval "$1" 2>&1 | tail -1; }
routerUp() { docker exec "$NODE" mongosh "$ROUTER" --quiet --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1; }
active() { N "systemctl is-active $1 2>/dev/null" | tr -d '\n'; }
cleanup() {
  N "systemctl disable --now cline cline-feeder cline-router cline-evictor cline-warmer.timer >/dev/null 2>&1;
     systemctl stop cline-warmer.service >/dev/null 2>&1; true" >/dev/null 2>&1
}
trap cleanup EXIT

echo "== install it the way the document says =="
cleanup
# The installer rather than its steps repeated here, so the procedure an
# operator runs is the one under test. See [[run-the-remedy-you-name]].
# The config this suite wrote last time is still there, and the installer's
# first-install branch is the one about to be checked. Measured: testservice
# passed 30/0 on a machine it had never run on and 29/1 on the next sweep,
# because install.sh correctly reported a config it had left alone. A suite that
# only passes the first time is a suite that reports the second run wrong.
docker exec "$NODE" rm -f /etc/cline/cline.yaml >/dev/null 2>&1
docker exec "$NODE" rm -rf /root/packaging >/dev/null 2>&1
docker cp packaging "$NODE":/root/packaging >/dev/null
INST=$(N "cd /root && bash packaging/install.sh /usr/local/bin/cline 2>&1")
chk "the installer runs clean"                    "0" "$(N "cd /root && bash packaging/install.sh /usr/local/bin/cline >/dev/null 2>&1; echo \$?" | tr -d '\n')"
chk "it creates the account the units run as"     "cline" \
    "$(N "id -un cline 2>/dev/null" | tr -d '\n')"
chk "and installs the units"                      "5" \
    "$(N "ls /etc/systemd/system/cline-* 2>/dev/null | wc -l" | tr -d '\n')"
chk "and the one unit that runs them all"         "true" \
    "$(N "test -f /etc/systemd/system/cline.service && echo true || echo false" | tr -d '\n')"
chk "and says the config is the operator's to write" "true" \
    "$(grep -q 'write /etc/cline/cline.yaml next' <<<"$INST" && echo true || echo false)"
# The order it prints is the one an operator follows, so it has to be the order
# docs/adoption.md gives. Step 7 there is the key rebuild, before the evictor:
# the registry only protects values it knows about, and letting the evictor
# remove a document whose key nothing claimed stops the constraint being
# enforced against it. The first version of this script left that step out.
KLINE=$(grep -n 'cline keys --rebuild' <<<"$INST" | head -1 | cut -d: -f1)
ELINE=$(grep -n 'cline-evictor' <<<"$INST" | head -1 | cut -d: -f1)
chk "and puts the key rebuild before the evictor"  "true" \
    "$([ -n "$KLINE" ] && [ -n "$ELINE" ] && [ "$KLINE" -lt "$ELINE" ] && echo true || echo false)"
# Its own databases and ports, so this suite cannot disturb another one, and
# log.file set on purpose: a daemon that logs to the journal would never touch
# the filesystem and ProtectSystem=strict would go untested.
N "cat > /etc/cline/cline.yaml <<'YAML'
hot:
  uri: \"$HOT\"
cold:
  uri: \"$COLD\"
log:
  file: \"/var/log/cline/cline.log\"
meta:
  db: \"$META\"
feeder:
  id: \"svc\"
  namespaces:
    - \"$DB.orders\"
  checkpoint_every: 1s
  max_await: 20ms
evictor:
  feeder_id: \"svc\"
  rate: 500
  rules:
    - ns: \"$DB.orders\"
      older_than: 20m
  backoff:
    min_oplog_window: 1m
warmer:
  rate: 500
  rules:
    - ns: \"$DB.orders\"
      back: 15m
  backoff:
    min_oplog_window: 1m
router:
  listen: \"0.0.0.0:27640\"
  dashboard: \"0.0.0.0:27650\"
  completeness: archive
  archive_wait: 5s
YAML
chown cline:cline /etc/cline/cline.yaml && chmod 0640 /etc/cline/cline.yaml" >/dev/null
for T in H C; do $T "db.getSiblingDB('$DB').dropDatabase(); db.getSiblingDB('$META').dropDatabase()" >/dev/null; done
N "systemctl daemon-reload" >/dev/null
chk "the config is readable by the account only"  "640 cline cline" \
    "$(N "stat -c '%a %U %G' /etc/cline/cline.yaml")"
# And now that one exists, the installer must not touch it. This is the branch
# that matters on an upgrade: a config overwritten with an example is a
# deployment pointed at nothing.
AGAIN=$(N "cd /root && bash packaging/install.sh /usr/local/bin/cline 2>&1")
chk "a re-install leaves the config alone"        "true" \
    "$(grep -q 'was left alone' <<<"$AGAIN" && echo true || echo false)"
chk "and the config is unchanged"                 "640 cline cline" \
    "$(N "stat -c '%a %U %G' /etc/cline/cline.yaml")"

echo "== what systemd itself makes of the files =="
# systemd-analyze verify names an unknown directive, which is how a unit written
# against a newer systemd than the target fails: the line is ignored with a log
# line nobody reads, and the protection it was there for is simply absent.
for u in cline-feeder cline-router cline-evictor cline-warmer; do
  BAD=$(N "systemd-analyze verify /etc/systemd/system/$u.service 2>&1 | grep -v '^$' | head -5")
  chk "$u.service verifies clean"                 "" "$BAD"
done
BAD=$(N "systemd-analyze verify /etc/systemd/system/cline-warmer.timer 2>&1 | grep -v '^$' | head -5")
chk "cline-warmer.timer verifies clean"           "" "$BAD"

echo "== the logrotate file, parsed rather than read =="
# It ships beside the units and it depends on them: `create 0640 cline cline`
# names the account they run as, so the file is wrong until that account exists.
# logrotate -d parses and does nothing, which is what makes it safe to run here.
docker cp packaging/logrotate/cline "$NODE":/root/clinelogrotate >/dev/null
# The mode install.sh gives it: a checkout made under umask 002 is 0664, and
# logrotate ignores a file group or others can write.
N "chown root:root /root/clinelogrotate && chmod 0644 /root/clinelogrotate" >/dev/null
LR=$(N "logrotate -d /root/clinelogrotate 2>&1 | grep -c '^error:'" | tr -d '\n')
chk "the logrotate file parses clean"             "0" "$LR"

echo "== the feeder as a service =="
# Emptied first, so what is read from it below is this run's: the wait for the
# change stream to open looks for a line an earlier run also wrote.
N "rm -f /var/log/cline/cline.log" >/dev/null 2>&1
N "systemctl enable --now cline-feeder" >/dev/null 2>&1
for _ in $(seq 1 30); do [ "$(active cline-feeder)" = "active" ] && break; sleep 1; done
chk "the feeder is active"                        "active" "$(active cline-feeder)"
# The claim under ProtectSystem=strict: the account can write where the config
# sends it. A read-only /var would leave the daemon up and the file empty.
for _ in $(seq 1 20); do
  SZ=$(N "stat -c %s /var/log/cline/cline.log 2>/dev/null || echo 0" | tr -d '\n')
  [ "$SZ" -gt 0 ] 2>/dev/null && break
  sleep 1
done
chk "and can write the log the config names"      "true" \
    "$([ "$SZ" -gt 0 ] 2>/dev/null && echo true || echo false)"
# Written to only once the change stream is open. A non-empty log says the
# daemon started, not that it is mirroring: the first lines are the version
# checks, and an insert made then is before the stream and never mirrored. On
# the Docker test box the insert won that race, and "it is really mirroring"
# read 0 with a feeder that mirrored everything after it.
for _ in $(seq 1 30); do
  N "grep -q 'msg=mirroring' /var/log/cline/cline.log" && break
  sleep 1
done
H "db.getSiblingDB('$DB').orders.insertOne({k:1, x:'before'})" >/dev/null
for _ in $(seq 1 30); do
  GOT=$(C "print(db.getSiblingDB('$DB').orders.countDocuments({k:1}))")
  [ "$GOT" = "1" ] && break
  sleep 1
done
chk "and it is really mirroring"                  "1" "$GOT"

# The installer's other half: run over a deployment that is already up, it has
# to say that nothing has been restarted yet and in which order to do it. A
# fresh-install message there would read as "you are done" to somebody upgrading
# at three in the morning.
UP=$(N "cd /root && bash packaging/install.sh /usr/local/bin/cline 2>&1")
chk "installing over a running deployment says so" "true" \
    "$(grep -q 'Nothing here restarted anything' <<<"$UP" && echo true || echo false)"
chk "and puts the routers last"                    "true" \
    "$(grep -q 'routers last' <<<"$UP" && echo true || echo false)"

echo "== Restart=always is what makes a standby =="
# Two halves. A second feeder is refused by the lease, which is what makes it
# safe to enable the unit on two hosts; and systemd brings this one back by
# itself after a kill -9, which is what makes the standby take over.
REFUSED=$(N "timeout 20 runuser -u cline -- /usr/local/bin/cline feeder --config /etc/cline/cline.yaml 2>&1 | head -3")
chk "a second feeder is refused by the lease"     "true" \
    "$(grep -q 'another feeder' <<<"$REFUSED" && echo true || echo false)"
OLDPID=$(N "systemctl show -p MainPID --value cline-feeder" | tr -d '\n')
N "kill -9 $OLDPID" >/dev/null 2>&1
for _ in $(seq 1 40); do
  NEWPID=$(N "systemctl show -p MainPID --value cline-feeder" | tr -d '\n')
  [ -n "$NEWPID" ] && [ "$NEWPID" != "0" ] && [ "$NEWPID" != "$OLDPID" ] && break
  sleep 1
done
chk "systemd brings the feeder back after kill -9" "true" \
    "$([ -n "$NEWPID" ] && [ "$NEWPID" != "0" ] && [ "$NEWPID" != "$OLDPID" ] && echo true || echo false)"
H "db.getSiblingDB('$DB').orders.insertOne({k:2, x:'after'})" >/dev/null
for _ in $(seq 1 40); do
  GOT2=$(C "print(db.getSiblingDB('$DB').orders.countDocuments({k:2}))")
  [ "$GOT2" = "1" ] && break
  sleep 1
done
chk "and the replacement mirrors what came next"  "1" "$GOT2"

echo "== the router as a service =="
N "systemctl enable --now cline-router" >/dev/null 2>&1
for _ in $(seq 1 40); do routerUp && break; sleep 1; done
chk "the router is active"                        "active" "$(active cline-router)"
chk "and answers on router.listen"                "2" \
    "$(R "print(db.getSiblingDB('$DB').orders.countDocuments({}))")"

echo "== SIGHUP, which is what logrotate sends =="
# Go terminates the process for an unhandled SIGHUP, and the handler that
# reopens a log file is only installed when there is a file. The units log to
# the journal, so they have none: measured, a router started that way was gone
# three seconds after kill -HUP.
#
# It is reachable from this repository's own packaging. The logrotate file
# signals every cline process by name, so a deployment that gives one daemon a
# file and leaves the others on the journal kills the others at the first
# rotation, and an operator's reflex reload does it by hand.
#
# Its own config, because the one this suite writes sets log.file on purpose to
# test ProtectSystem, and with a file the handler is installed and this would
# pass without proving anything.
N "sed -e '/^log:/,+1d' -e 's|^  listen:.*|  listen: \"0.0.0.0:27645\"|' -e 's|^  dashboard:.*|  dashboard: \"\"|' /etc/cline/cline.yaml > /root/nolog.yaml" >/dev/null
chk "the probe config has no log file"            "0" \
    "$(N "grep -c 'file:' /root/nolog.yaml" | tr -d '\n')"
# exec, so the wrapper shell is replaced rather than left beside the router:
# pgrep -f matches the wrapper's command line too, and two pids run together by
# tr became one garbage number that kill could not find. Measured on the first
# version of this check, which then failed three ways for one reason.
ND "exec cline router --config /root/nolog.yaml > /root/nolog.out 2>&1"
# Waited for rather than slept at. A router surveys every tiered namespace
# before it listens, and under a sweep that takes longer than any number written
# here.
for _ in $(seq 1 45); do
  HUPPID=$(N "pgrep -f 'config /root/nolog[.]yaml'" | tr -d '\n')
  [ -n "$HUPPID" ] && break
  sleep 1
done
chk "a router is running with no log file"        "true" \
    "$([ -n "$HUPPID" ] && echo true || echo false)"
N "kill -HUP $HUPPID" >/dev/null 2>&1
sleep 3
chk "and it survives SIGHUP"                      "true" \
    "$(N "kill -0 $HUPPID 2>/dev/null && echo true || echo false" | tr -d '\n')"
chk "and says there is nothing to reopen"         "true" \
    "$(N "grep -q 'nothing to reopen' /root/nolog.out && echo true || echo false" | tr -d '\n')"
N "kill -TERM $HUPPID" >/dev/null 2>&1

echo "== a restart with a client connected =="
# The unit says Restart=always and the rolling upgrade says to restart the
# routers last, one host at a time. Both assume a stop that ends.
#
# It did not. A router waits for its connection goroutines, and those are parked
# in a blocking read on sockets an application's pool holds open for ever:
# measured, a router with one idle client was still running 60 seconds after
# SIGTERM, against one second with none. systemd then waits out TimeoutStopSec
# and sends SIGKILL, so every restart took a minute and a half and ended in the
# ungraceful stop the procedure exists to avoid.
#
# The margin here is large on purpose: prompt is about a second, broken is
# ninety, so thirty tells them apart on any machine.
docker exec -d "$NODE" bash -c "mongosh '$ROUTER' --quiet --eval 'db.adminCommand({ping:1}); sleep(120000)' > /root/idleclient.out 2>&1"
sleep 4
chk "a client is connected"                       "true" \
    "$(N "pgrep -f 'mongosh.*27640' >/dev/null && echo true || echo false" | tr -d '\n')"
T0=$(date +%s)
N "systemctl restart cline-router" >/dev/null 2>&1
T1=$(date +%s)
chk "restarting with a client connected is prompt" "true" \
    "$([ $((T1-T0)) -lt 30 ] && echo true || echo false)"
echo "  the restart took $((T1-T0))s"
for _ in $(seq 1 40); do routerUp && break; sleep 1; done
chk "and it is serving again"                     "active" "$(active cline-router)"
N "pkill -f 'mongosh.*2764[0]'" >/dev/null 2>&1

echo "== the warmer is the one that is not a daemon =="
# The claim the unit is built on. A oneshot that has run is inactive with
# Result=success and NRestarts=0; the same file written as the other three would
# be active, or restarting, for ever.
N "systemctl start cline-warmer.service" >/dev/null 2>&1
for _ in $(seq 1 30); do [ "$(active cline-warmer)" != "activating" ] && break; sleep 1; done
sleep 3
chk "the warmer runs and exits"                   "inactive" "$(active cline-warmer)"
chk "it succeeded rather than failed"             "success" \
    "$(N "systemctl show -p Result --value cline-warmer.service" | tr -d '\n')"
chk "and nothing restarted it"                    "0" \
    "$(N "systemctl show -p NRestarts --value cline-warmer.service" | tr -d '\n')"
N "systemctl enable --now cline-warmer.timer" >/dev/null 2>&1
chk "the timer is what schedules it"              "active" "$(active cline-warmer.timer)"
chk "and it has a next run"                       "true" \
    "$(N "systemctl list-timers --all cline-warmer.timer --no-legend | grep -q cline-warmer && echo true || echo false" | tr -d '\n')"

echo "== a restart does not resume eviction =="
N "runuser -u cline -- /usr/local/bin/cline pause --config /etc/cline/cline.yaml --reason 'testservice'" >/dev/null 2>&1
N "systemctl enable --now cline-evictor" >/dev/null 2>&1
for _ in $(seq 1 30); do [ "$(active cline-evictor)" = "active" ] && break; sleep 1; done
chk "the evictor is active"                       "active" "$(active cline-evictor)"
N "systemctl restart cline-evictor" >/dev/null 2>&1
sleep 8
chk "and comes back paused"                       "true" \
    "$(N "grep -c 'eviction is paused by an operator' /var/log/cline/cline.log" | tr -d '\n' | awk '{print ($1+0>0)?"true":"false"}')"
N "runuser -u cline -- /usr/local/bin/cline resume --config /etc/cline/cline.yaml" >/dev/null 2>&1

echo "== the one unit, with the short config =="
# What install.sh now tells an operator to do: one unit, and a config that
# names each collection once. The per-daemon units are stopped first, since the
# two are not meant to share a host.
N "systemctl disable --now cline-feeder cline-router cline-evictor cline-warmer.timer >/dev/null 2>&1; true" >/dev/null
N "cat > /etc/cline/cline.yaml <<'YAML'
hot: \"$HOT\"
cold: \"$COLD\"
listen: \"0.0.0.0:27640\"
collections:
  $DB.orders: 20m
log:
  file: \"/var/log/cline/cline.log\"
meta:
  db: \"$META\"
feeder:
  id: \"svc\"
evictor:
  backoff:
    min_oplog_window: 1m
warmer:
  backoff:
    min_oplog_window: 1m
YAML
chown cline:cline /etc/cline/cline.yaml && chmod 0640 /etc/cline/cline.yaml" >/dev/null
N ": > /var/log/cline/cline.log" >/dev/null
N "systemctl enable --now cline" >/dev/null 2>&1
for _ in $(seq 1 90); do routerUp && break; sleep 1; done
chk "systemctl enable --now cline brings a router up" "true" "$(routerUp && echo true || echo false)"
chk "and the unit is active"                      "active" "$(active cline)"
for _ in $(seq 1 30); do N "grep -q 'msg=running' /var/log/cline/cline.log" && break; sleep 1; done
chk "every daemon started, in its log file"       "true" \
    "$(N "grep -q 'msg=running' /var/log/cline/cline.log && grep -q 'component=feeder' /var/log/cline/cline.log && echo true || echo false" | tr -d '\n')"
R "db.getSiblingDB('$DB').orders.insertOne({_id:'one-unit'})" >/dev/null
for _ in $(seq 1 20); do [ "$(C "print(db.getSiblingDB('$DB').orders.countDocuments({_id:'one-unit'}))")" = 1 ] && break; sleep 1; done
chk "a write through it reaches the archive"     "1" \
    "$(C "print(db.getSiblingDB('$DB').orders.countDocuments({_id:'one-unit'}))")"
N "systemctl stop cline" >/dev/null 2>&1
chk "it stops"                                    "inactive" "$(active cline)"
chk "cleanly rather than killed"                  "success" \
    "$(N "systemctl show -p Result --value cline.service" | tr -d '\n')"

echo
echo "================================"
echo "PASS $PASS   FAIL $FAIL"
[ $FAIL -gt 0 ] && printf 'failed: %s\n' "${FAILED[*]}"
exit $FAIL
