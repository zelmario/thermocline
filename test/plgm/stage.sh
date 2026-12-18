#!/bin/bash
# Drives test/plgm/app.sh on the Hetzner staging app node, from this machine.
#
#   test/plgm/stage.sh setup                    plgm from the Docker box, sysstat, the rig
#   RECORDS=40000000 test/plgm/stage.sh load    once: seed and date the archive
#   MODE=alone test/plgm/stage.sh run           a worker ladder against rsCold
#   MODE=warm test/plgm/stage.sh run            fill the fast tier with the last AGE
#   MODE=tc KEEPHOT=1 test/plgm/stage.sh run    a ladder through Thermocline on that
#   test/plgm/stage.sh fetch DIR                copy every result here
#   test/plgm/stage.sh webui                    plgm's Web UI on the app node, port 9999
#   WEBUI=1 MODE=alone test/plgm/stage.sh run   the ladder as a sweep in that Web UI
#   test/plgm/stage.sh cap on|off               the archive as an outgrown cluster, or not
#   CAP_CACHE=1 CAP_IOPS=1000 ... cap on        a tighter one (defaults 2.5 GB, 3,000 IOPS)
#   CAP_CACHE=1 CAP_MEM=2500M ... cap on        the November blog's archive: 1 GB cache in 2.5 GB
#   QUERIES=queries-store.json ... run          only point reads by _id, the store of the blog and plgm#5
#   ARCHIVE_READS=16 ... run                    router.archive_read_concurrency: 16
#
# A run records vmstat and iostat every 5s on every node, and pidstat for cline
# and plgm on the app node, so a result says which machine ran out first.
# COLDSTART=1 (the default) restarts all six mongod and drops the page cache
# before an alone or tc run, so neither arm starts on pages the other warmed.
#
# plgm comes from the Docker box (BOX), built there from the v7.4.0 tag.
set -uo pipefail
cd "$(dirname "$0")/../.."
H=deploy/hetzner
BOX=${BOX:-$(cat .box 2>/dev/null)}
: "${BOX:?set BOX to the Docker test box as user@host, or write it to .box}"
IPS=$(cd $H && bash tf.sh output -json public_ips)
HDIR=$PWD/$H PUB=$IPS PRIV=$(cd $H && bash tf.sh output -json private_ips)
. $H/nodes.sh
APP=$(ip app)
[ -n "$APP" ] && [ "$APP" != null ] || { echo "no app node in the terraform state" >&2; exit 2; }
DBS=$(echo "$IPS" | jq -r 'keys[] | select(test("^(hot|cold)[0-9]$"))')
ENV="RECORDS=${RECORDS:-40000000} SECS=${SECS:-180} DIST=${DIST:-latest} AGE=${AGE:-30d} LIVE=${LIVE:-true}"
ENV="$ENV ${WORKERS:+WORKERS='$WORKERS'} ${KEEPHOT:+KEEPHOT=$KEEPHOT} ${TAG:+TAG=$TAG} ${STALE:+STALE=$STALE} ${COPYUP:+COPYUP=$COPYUP} ${ARCHIVE_READS:+ARCHIVE_READS=$ARCHIVE_READS} ${PRIV_TTL:+PRIV_TTL=$PRIV_TTL} ${FEEDER_PPROF:+FEEDER_PPROF=$FEEDER_PPROF} ${FEEDER_V:+FEEDER_V=$FEEDER_V} ${ARCHIVE_FROM:+ARCHIVE_FROM=$ARCHIVE_FROM} ${CLINE:+CLINE=$CLINE} ${OLDCFG:+OLDCFG=$OLDCFG} ${TPR:+TPR=$TPR} ${QUERIES:+QUERIES=$QUERIES}"
ENV="$ENV ${WEBUI:+WEBUI=$WEBUI} ${PAUSE:+PAUSE=$PAUSE} ${LABEL:+LABEL='$LABEL'}"
ENV="$ENV ${COLLS:+COLLS=$COLLS} ${FIND_PCT:+FIND_PCT=$FIND_PCT} ${UPDATE_PCT:+UPDATE_PCT=$UPDATE_PCT} ${INSERT_PCT:+INSERT_PCT=$INSERT_PCT} ${AGG_PCT:+AGG_PCT=$AGG_PCT}"

ship() {
  tar -cz -C test/plgm app.sh orders.json queries.json queries-store.json orders-shop.json queries-shop.json | $SSH root@"$APP" "mkdir -p /root/plgm-rig /root/plgm-out && tar -xz -C /root/plgm-rig"
}

# detach LABEL MODE: app.sh started on the app node outside this ssh session,
# then waited on; progress lines are echoed here as they appear.
detach() {
  local l=$1 mode=$2 seen rc n
  seen=$($SSH root@"$APP" "touch /root/plgm-out/progress.out; wc -l < /root/plgm-out/progress.out") || return 2
  $SSH root@"$APP" "rm -f /root/plgm-out/$l.rc; cd /root/plgm-rig && setsid nohup bash -c \"MODE=$mode $ENV bash app.sh > /root/plgm-out/$l.console 2>&1; echo \\\$? > /root/plgm-out/$l.rc\" > /dev/null 2>&1 < /dev/null &" || return 2
  while :; do
    sleep 30
    n=$($SSH root@"$APP" "wc -l < /root/plgm-out/progress.out" 2>/dev/null) || continue
    if [ "${n:-0}" -gt "$seen" ]; then
      $SSH root@"$APP" "sed -n '$((seen + 1)),${n}p' /root/plgm-out/progress.out" 2>/dev/null && seen=$n
    fi
    rc=$($SSH root@"$APP" "cat /root/plgm-out/$l.rc 2>/dev/null") || continue
    if [ -n "$rc" ]; then
      $SSH root@"$APP" "tail -n +$((seen + 1)) /root/plgm-out/progress.out" 2>/dev/null
      [ "$rc" = 0 ] || $SSH root@"$APP" "tail -5 /root/plgm-out/$l.console" 2>/dev/null
      return "$rc"
    fi
  done
}

coldstart() {
  local n b
  # A restart throws away an index build in progress and mongod starts it again
  # from the first document. On 2026-12-04 the feeder's tombstone index on 40M
  # archived orders was still building through a whole tc ladder, then was
  # restarted by the next coldstart: both measured a busy archive.
  b=$($SSH root@"$APP" "for s in hot cold; do u=\$(awk -v s=\$s: '\$1==s{f=1;next} f&&\$1==\"uri:\"{gsub(/\"/,\"\",\$2);print \$2;exit}' /etc/thermocline/cline.yaml);
    mongosh \"\$u\" --quiet --eval 'print(db.getSiblingDB(\"admin\").aggregate([{\$currentOp: {allUsers: true}}, {\$match: {\"command.createIndexes\": {\$exists: true}}}]).toArray().length)' 2>/dev/null | tail -1; done" | awk '{s += $1} END {print s + 0}')
  [ "$b" = 0 ] || { echo "coldstart: $b index builds in progress; wait for them, a restart starts them over" >&2; return 2; }
  for n in $DBS; do
    $SSH root@"$(ip "$n")" "systemctl stop mongod && sync && echo 3 > /proc/sys/vm/drop_caches && systemctl start mongod" &
  done
  wait
  for _ in $(seq 60); do
    $SSH root@"$APP" "for s in hot cold; do u=\$(awk -v s=\$s: '\$1==s{f=1;next} f&&\$1==\"uri:\"{gsub(/\"/,\"\",\$2);print \$2;exit}' /etc/thermocline/cline.yaml);
      mongosh \"\$u\" --quiet --eval 'const s=rs.status(); print(s.members.every(m => [\"PRIMARY\",\"SECONDARY\"].includes(m.stateStr)) && s.members.some(m => m.stateStr===\"PRIMARY\"))' 2>/dev/null | tail -1; done" 2>/dev/null |
      grep -c true | grep -q 2 && { echo "coldstart: both sets up with cold caches"; return 0; }
    sleep 5
  done
  echo "coldstart: the sets did not come back in 5 minutes" >&2
  return 2
}

case "${1:-}" in
setup)
  for n in app $DBS; do
    $SSH root@"$(ip "$n")" "command -v iostat >/dev/null || timeout 300 apt-get install -y -q sysstat >/dev/null; command -v iostat pidstat | wc -l" |
      grep -q 2 || { echo "setup: no sysstat on $n" >&2; exit 2; }
  done
  # PLGM_BOX: which plgm binary on the box, ~/plgm-shop/plgm for the shop mix (find sort, <now/d>).
  ssh "$BOX" "cat ${PLGM_BOX:-~/plgm/plgm}" | $SSH root@"$APP" "cat > /root/plgm && chmod +x /root/plgm && /root/plgm --version 2>&1 | head -1" || exit 2
  ship && echo "setup: done on $APP"
  ;;
load)
  ship
  detach load load
  ;;
run)
  ship
  M=${MODE:-alone}
  L=$M${KEEPHOT:+-hot}${TAG:+-$TAG}
  if [ "${COLDSTART:-1}" = 1 ] && [ "$M" != warm ]; then coldstart || exit 2; fi
  for n in app $DBS; do
    $SSH root@"$(ip "$n")" "mkdir -p /root/mon && cd /root/mon && pkill -x vmstat; pkill -x iostat; pkill -x pidstat;
      setsid nohup vmstat -t 5 > $L-$n.vmstat 2>&1 < /dev/null & setsid nohup iostat -xmt 5 > $L-$n.iostat 2>&1 < /dev/null &
      if [ $n = app ]; then setsid nohup pidstat -u -r -h -C 'cline|plgm' 5 > $L-$n.pidstat 2>&1 < /dev/null & fi
      true" || echo "run: no monitoring on $n" >&2
  done
  detach "$L" "$M"
  rc=$?
  for n in $DBS app; do
    $SSH root@"$(ip "$n")" "pkill -x vmstat; pkill -x iostat; pkill -x pidstat; tar -cz -C /root/mon ." 2>/dev/null |
      $SSH root@"$APP" "mkdir -p /root/plgm-out/mon && tar -xz -C /root/plgm-out/mon" 2>/dev/null
  done
  exit $rc
  ;;
webui)
  ship
  $SSH root@"$APP" "cd /root/plgm-rig && MODE=webui $ENV bash app.sh" || exit 2
  echo "webui: ssh -L 9999:127.0.0.1:9999 root@$APP, then open http://127.0.0.1:9999"
  ;;
cap)
  # The archive as the cluster it stands for, one the data has outgrown: a
  # 2.5GB WiredTiger cache, mongod's memory with the page cache in it held to
  # 4GB, and 3,000 IOPS each way on the data volume. The shape of the 2026-10
  # YCSB runs (1.6x to 3.1x); a result measured with it says so.
  case "${2:-}" in
  on)  conf="cacheSizeGB: ${CAP_CACHE:-2.5}" ;;
  off) conf='' ;;
  *) echo "cap on|off" >&2; exit 2 ;;
  esac
  for n in $(echo "$DBS" | grep cold); do
    $SSH root@"$(ip "$n")" "set -e
      sed -i '/cacheSizeGB/d' /etc/mongod.conf
      if [ -n '$conf' ]; then
        grep -q '^  wiredTiger:' /etc/mongod.conf || sed -i 's/^storage:/storage:\n  wiredTiger:\n    engineConfig:\n      $conf/' /etc/mongod.conf
        grep -q cacheSizeGB /etc/mongod.conf || sed -i 's/^    engineConfig:/    engineConfig:\n      $conf/' /etc/mongod.conf
        dev=\$(findmnt -no SOURCE --target \$(awk '/dbPath:/{print \$2}' /etc/mongod.conf))
        mkdir -p /etc/systemd/system/mongod.service.d
        printf '[Service]\nMemoryMax=${CAP_MEM:-4G}\nIOReadIOPSMax=%s ${CAP_IOPS:-3000}\nIOWriteIOPSMax=%s ${CAP_IOPS:-3000}\n' \$dev \$dev > /etc/systemd/system/mongod.service.d/cap.conf
      else
        rm -f /etc/systemd/system/mongod.service.d/cap.conf
      fi
      systemctl daemon-reload
      echo $n: \$(grep -c cacheSizeGB /etc/mongod.conf) cache cap, \$(ls /etc/systemd/system/mongod.service.d/cap.conf 2>/dev/null | wc -l) systemd cap" || exit 2
  done
  # The cache size takes effect at the next restart, but daemon-reload applies
  # MemoryMax to the running mongod at once: on 2026-12-17 CAP_MEM=2500M
  # OOM-killed all three archive members, still on the default cache. Restart
  # them after a cap that lowers memory below what they use.
  echo "cap: cache size at the next restart (every run's coldstart); memory and IOPS limits now"
  ;;
fetch)
  D=${2:?fetch needs a directory}
  mkdir -p "$D" && $SSH root@"$APP" "tar -cz -C /root plgm-out" | tar -xz -C "$D" && echo "fetch: $D/plgm-out"
  ;;
*)
  sed -n 2,16p "$0"; exit 2
  ;;
esac
