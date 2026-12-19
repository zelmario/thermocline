# Prometheus, and what to alert on

Every metric the daemons publish, the nine signals worth waking somebody for, and the rules themselves.

Part of [Thermocline](../README.md).

### Prometheus

The same address serves `/metrics` in the Prometheus text format: commands and
latency as a histogram per class, the copy-up, refusal, duplicate-key and
stale-read counters, documents and bytes per namespace and tier, and

    thermocline_mirroring_lag_seconds

which is the first alert to build, and beside it

    thermocline_mirroring_cluster_time_behind_seconds

which is the bar a fall-through read actually has to clear. Rule 2b below says
why the two are not interchangeable.

What clearing that bar costs a read is its own histogram:

    thermocline_freshness_wait_seconds

It is the time a read that fell through spent waiting for mirroring before the
archive was asked. The archive class's latency includes it without saying how
much of it this is, which is the number `feeder.position_every` moves. On the
Hetzner staging pair under the shop on 2026-10-09 it averaged 16.5ms at the 5ms
default, and 28.1ms at the old 20ms.

**`mirroring_lag_seconds` is exported by the proxy rather than by the feeder on
purpose.** The proxy already reads the feeder's published
position on every fallback read, so it knows the lag continuously, and a gauge
published by the feeder itself goes silent exactly when the feeder dies, which
is the moment the number matters. Scraped from the proxy, a dead feeder reads
as lag climbing, which is what an alert can see.

```yaml
scrape_configs:
  - job_name: thermocline
    static_configs:
      - targets: ["router-1.internal:27101"]
```

#### Why a cache can hold nothing

`thermocline_cache_invalidated_total` is the number to read when the hit rate is
zero and nothing else explains it. **A write to a collection drops every held
answer that read it**, which is what makes the cache safe to run in front of a
database people are writing to, and it is also why the feature does nothing on a
write-heavy collection.

The arithmetic is worth doing before blaming the cache. On the four-hour
two-application run, the shop placed **8.6 orders a second** and asked for a
monthly revenue report **1.7 times a second**. A held report therefore survives
about **0.12 seconds**, and almost every report arrives to find its answer
already dropped. The measured hit rate on that shape was about 1%, which is what
those two numbers predict.

So read them together:

    cache_hits_total        near zero
    cache_forgotten_total   climbing with your write rate   -> the cache is being emptied
    cache_forgotten_total   near zero as well               -> nothing repeats; see cline cache

Read `cache_forgotten_total` here, not `cache_invalidated_total`. The second
counts only answers that were held, and on a collection written this often few
ever are, so it stays low while writes empty the cache.

The first case is not a cache that cannot learn. It is a cache working exactly
as designed on a workload it cannot help, and the remedy is to cache a
collection that is read far more than it is written, not to tune anything.

#### Change streams

`thermocline_change_streams_total` counts streams opened over tiered data, on a
collection, a database or the whole deployment. `thermocline_events_hidden_total`
counts the tiering events removed from their batches: an eviction that would
have read as the application deleting a document, a copy-up that would have read
as an insert it never made.

Read them together. Neither pages. A stream open with documents moving
underneath it and `events_hidden_total` flat is the pair worth looking at,
because it is what suppression failing would look like, and four defects in that
sieve have been fixed so far. The counter existed and reached no operator at all
until 2026-09-18.

`thermocline_streams_resumed_total` counts getMores on a stream this proxy did
not open, which it tells to resume from their last token. A stream's cursor
lives on MongoDB and outlives the proxy process that opened it, and the stages
the proxy runs for it do not, so after a restart the driver is sent back to open
a fresh one. A few after each proxy restart are expected. A count that rises with
no restart means clients are reaching a proxy other than the one that opened
their stream.

#### The query cache

Ten series appear only when `router.cache.enabled` is true, because a hit
rate of zero published for a cache nobody turned on reads as a cache that is not
working:

    thermocline_cache_hits_total
    thermocline_cache_misses_total
    thermocline_cache_miss_reasons_total{reason="unknown|empty|expired"}
    thermocline_cache_learned_total
    thermocline_cache_rejected_total
    thermocline_cache_invalidated_total
    thermocline_cache_forgotten_total
    thermocline_cache_spared_total
    thermocline_cache_entries
    thermocline_cache_bytes

The hit rate over the first two is what says whether enabling it was worth it.
The other four are for the case that rate cannot explain. `cache_bytes` against
your `max_bytes` says whether the cache is evicting to stay inside its budget;
`cache_entries` against `max_queries` says the same for the table of watched
queries. `cache_rejected_total` is the one that catches the surprise: a cache
handed replies over 256KB learns from them and holds none of them, so it looks
idle from the hit rate alone and the reason is visible nowhere else.

`cache_invalidated_total` and `cache_spared_total` are what writes do to it. A
write drops a held answer only when it could have changed it. An insert is
checked against the answer's filter, and an update against the fields the
answer read. `invalidated` counts the answers a write dropped, and `spared`
the ones it left in place. Deletes, replacements, upserts, and any query or
write the proxy cannot read completely still drop everything that read the
collection. So a collection whose writes are mostly deletes shows `invalidated`
climbing and `spared` flat, and that is the cache working as designed.

`cache_forgotten_total` is the one that was missing, and its absence hid the
real cost of writes for two months. A query is held from its second sighting, so
a write that drops a held answer also drops what was learned about every query
on that collection still waiting for its second sighting. The next asking starts
again from nothing. On the staging shop, five minutes with `max_queries: 2000`:

    cache_invalidated_total                  335
    cache_forgotten_total                 53,842
    cache_miss_reasons_total{unknown}     53,936   of 56,474 misses

`cache_miss_reasons_total` says which of three things a miss was. `unknown` is a
query not being watched: never asked, forgotten by a write, or evicted at
`max_queries`. `empty` is a watched query with no answer held yet. `expired` is a
held answer past its learned TTL. When `unknown` dominates, compare
`cache_forgotten_total` with `cache_entries`: forgotten climbing with entries
well below `max_queries` means writes, and raising `max_queries` will not help;
entries pinned at `max_queries` means the table is too small.

There is no alert on any of them, on purpose. A cache that is not paying is a
tuning question, not a page, and the two things it could get wrong that *are*
worth paging on are already covered: a stale answer would show as a wrong
answer, and the memory is bounded by configuration rather than by an alert.

`thermocline_key_registry_rows` is how many unique-key claims the fast tier
holds. A claim is permanent on purpose, so it grows with history and only
`cline keys --prune` removes the ones nothing holds, which is an operator's
obligation with nothing else asking for it. Measured: 300 inserts into a
collection with one unique index and then deleting all 300 leaves nought
documents on either tier and 300 claims, about 100 bytes each, on the expensive
one.

There is no rule on it, because no number is wrong on its own. What matters is
this climbing while the data it constrains does not, and only somebody who knows
the application can say that. Watch it beside the collection counts on the
dashboard.

The feeder publishes its counters the way the evictor and the warmer do, under
`thermocline_daemon_documents_total{daemon="feeder:<id>"}`:

    outcome="mirrored"               documents copied into the archive
    outcome="tombstoned"             documents marked deleted there
    outcome="unmirrorable"           documents the archive refused and this gave up on
    outcome="inserts_over_existing"  inserts mirrored onto an _id the archive already held
    outcome="resurrections_undone"   copy-ups that put back a deleted document, removed again

`unmirrorable` has a rule below and should be zero: each one is a document the
archive will never hold while the fast tier does, so the evictor will never
remove it and a read that falls through will never find it.

`inserts_over_existing` has no rule, deliberately, because it counts a shape
rather than a fault. Through the proxy an insert for an `_id` the archive holds
live is refused as a duplicate key, so a write straight at the fast tier's
mongod raises this and nothing else does, except an application that deletes an
`_id` and uses it again, which is legitimate and raises it too. Measured on a
shop run of 348 mirrored batches with copy-ups and evictions underneath: zero.
On one write made straight at the fast tier: one. On a delete and re-insert of
the same `_id` through the proxy: also one. So it is a number to go and look at
rather than one to be woken by, and a deployment where it climbs without anybody
reusing `_id`s has a writer that is not going through the proxy.

`resurrections_undone` counts a race the feeder repairs rather than a fault to
act on. A copy-up reads the archive and then inserts, and a delete landing in
between, often from another proxy, is undone by the insert: the fast tier held
the deleted document live, and the proxy answered it, until 2026-09-30. The
feeder sees the delete and the copy-up's insert in the fast tier's own order, so
it removes the document again and says so in its log. Measured with a
transaction warming 3,000 orders while one of them was deleted through a second
proxy: 12 of 12 rounds put it back before, and every one was removed after. A
steady trickle is expected on a deployment that deletes documents a warm or a
write is copying up. What each one leaves is a few milliseconds in which the
proxy answers the deleted document, so a rate that climbs with traffic says
those windows are adding up.


### What to alert on

Twelve signals, and the reason each one is worth waking somebody for. Everything
here is already published; what was missing was saying which numbers mean
something.

**1. `thermocline_panics_total` above zero. Page.** A panic is a defect, with a
stack in the log, and the connection it happened on was closed. Nothing about
the tiering is wrong at that moment, but something the proxy was asked to do it
could not, and the next client to ask will hit it too.

**2. `thermocline_stale_reads_total` above zero. Page.** A read fell through to
the archive and was answered before mirroring reached the moment the read
started, so it may miss a write that already returned. Every other counter here
is about work; this one is about a wrong answer.

**2b. `thermocline_mirroring_cluster_time_behind_seconds` above zero, beside
rule 2.** This is the bar rule 2 actually fires on, and rule 3 below is not it.

A fall-through read clears two bars: the feeder's published instant against the
instant the read began, which is what `mirroring_lag_seconds` measures, and the
feeder's published cluster time against the newest `operationTime` this proxy
has already handed a client. The second is the binding one on any deployment
with traffic, because a busy proxy always has a fresh `operationTime` to clear
while a feeder that has fallen behind does not.

Only the first was exported until 2026-09-18, which is what rule 3 watches. So
`stale_reads_total` could rise with every graph flat. Measured on the four-hour
two-application run that day: eleven stale reads inside one second while
`mirroring_lag_seconds`, sampled every five seconds throughout, read 24ms three
seconds before and 14ms five seconds after, and the feeder logged nothing
because nothing failed.

Zero is healthy. When rule 2 pages, read this one to tell a feeder that is
behind from a barrier that fired for another reason, and read the proxy's
`which bar the freshness wait gave up on` line, which carries both timestamps.

**2c. `thermocline_stale_refusals_total` above zero. Page.** Rule 2's event
under `router.freshness: strict`, the default, where it is an error instead of
a wrong answer: a read or a write needed the archive, waited
`router.archive_wait` for mirroring, and was refused. Every one is an error an
application saw. They are counted in `refused_total` as well, beside every
refusal made on purpose, which is why they need a rule of their own. Measured
on a degraded staging volume on 2026-10-30: 9,314 in five minutes, with rule 2
quiet throughout, because nothing was answered stale.

**2d. `thermocline_mirroring_lag_seconds` above half of
`thermocline_archive_wait_seconds`. Warn.** The warning before rule 2c. A read
that falls through waits for mirroring up to `router.archive_wait`, five seconds
by default, and is refused past it, so a lag climbing towards that number is
reads about to fail. Rule 3 below fires at ten minutes, which is about eviction
and far too late for this. `archive_wait_seconds` is the configured value,
published so the rule does not restate it.

**3. `thermocline_mirroring_lag_seconds` above the eviction notice's lifetime.
Page.** Past that point the evictor stops, which is the safe behaviour, and a
delete the feeder reaches after the notice has expired is read as the
application's own and the document is lost from both tiers. The config refuses
the combination that would allow it, so this alert is about the lag getting
there. Warn at a minute, page at ten.

**3b. `thermocline_not_superset_namespaces` above zero. Page.** The archive is
missing documents the fast tier holds, because its unique index refused them and
mirroring gave up rather than retrying for ever. While that stands, the archive
is not the superset every fall-through read rests on, so those reads are refused
instead of being answered short. `thermocline_not_superset_documents` is the
list to work through, the feeder's log names each one as it gives up, and
`cline preflight` prints them all with the index and the colliding key. This is a state, where the unmirrorable counter beside it
is an event: that one fires when a document is given up and goes quiet, this one
stays up until somebody resolves it.

**4. `thermocline_refused_total` rising. Investigate, do not page.** The proxy
would not answer a command, and every refusal names its reason in the log. A
steady trickle is an application asking for something this system does not do; a
step change means completeness claims no longer cover what is being asked, which
is usually a warm that has not run.

Read the *shape* of the curve, not the value, and read the log before concluding
anything. Several ordinary things refuse on purpose: a pipeline reading an
untiered collection, a transaction spanning both tiers, a write the archive's
unique index already holds. A report that runs every hour and joins a reference
collection puts a step in this counter on a schedule and nothing is wrong. That
is why the pilot's own soak stopped asserting this counter is zero and started
holding it to the refusals the comparison itself reported: a number that grows
for a good reason teaches whoever is watching to stop watching it.

**5. `thermocline_daemon_seconds_since_pass` climbing. Page at ten minutes.** A
daemon that has stopped shows this climbing rather than going silent, which is
the whole reason it is a gauge from the last published report rather than a
heartbeat. The feeder stopping is the serious one: mirroring stops, the evictor
halts behind it, and every fall-through read pays the freshness barrier.

The warmer is the exception. It runs from `cline-warmer.timer`, hourly, and
reports once at the end of each run, so ten minutes after a run its gauge is
past ten minutes for the rest of the hour. The shipped rules page on the
feeder and the evictor at ten minutes and open a ticket on the warmer at two
hours and ten minutes, two missed runs. Change that bar with the timer. A
single pass longer than ten minutes also fires, which is what a first sweep
after an adoption can be: expected then, and the log says the sweep is
working. A `--dry-run` no longer resets the gauge of a daemon that reported
real work, so running one to look into a stuck evictor leaves the page
standing.

**6. `thermocline_daemon_gauge{gauge="clock_skew_seconds"}` past a minute.
Investigate.** Nothing here loses data over it any more: everything the
archive's own TTL monitor dates is now stamped by the archive as it is written,
including the eviction announcements, which used to be the way a clock could
destroy documents. What a clock still shifts is the windows measured against
your documents' own dates, an eviction cutoff and a warm window, by about this
much. Negative is behind. The evictor measures it against the archive on every
pass.

Every daemon publishes into this one family, by whatever route it has: the
evictor in its report, the feeder in the position record it writes several times
a second, and the proxy by measuring its own. The rules below select on the
gauge name rather than the daemon, so all of them are covered without a rule
each. The other two matter less than the evictor and are worth watching anyway:
mirroring lag and the freshness barrier are both worked out by subtracting one
host's instant from another's, and both are corrected for exactly this reading,
so a correction nobody can see is a correction nobody can check.

**7. A series that is absent, which is the failure no threshold catches.** Every
alert above compares a number, and a daemon that never started publishes no
number at all: the evictor's `seconds_since_pass` climbs when it stops and does
not exist when it was never run, so `> 600` never fires. Name the daemons you
expect and alert on their absence.

Mirroring is handled in the export instead, because it is the one that matters
most: with no position and no checkpoint, `thermocline_mirroring_lag_seconds`
reports `+Inf` rather than vanishing, so the first alert anyone builds fires for a
feeder that has never run as well as one that has stopped. The proxy's own
absence is the scrape target going down, which is `up == 0` on the job.

**8. `thermocline_claim_grace_reads_total` above zero, if you set
`router.claim_grace`. Page.** Every read it counts was answered from a
completeness claim the proxy could not check, because the archive was
unreachable. That is the trade you asked for, and it is also the only signal
that says the trade is being taken: the answers are correct if the archive is
down and short if only this proxy is cut off, and the counter cannot tell those
apart. Find out which it is. On a deployment that leaves the grace off this
counter stays at zero for ever, so the alert costs nothing.

**9. `thermocline_unauthorized_total` or `thermocline_unreadable_total` above
zero. Investigate.** The first is a client reading a collection it has no
permission for, refused. The second is a message the proxy could not inspect,
which means it was forwarded unguarded; a compressed connection is the cause, and
the remedy is removing the client's compressors.

**10. `thermocline_eviction_paused_seconds` above an hour. Ticket.** `cline
pause` is a step in the restore procedure and the fast tier grows for as long as
it is held: nothing is removed, and the only thing that ends it is `cline
resume`. A hold that is forgotten is its own outage, and no other signal says
why, because every daemon is running and reporting healthy passes.

The gauge is read from the archive's own record of when the hold was taken, so
it survives a proxy restart and cannot be reset by one. It is exported as zero
while nothing is held rather than going missing, for the same reason mirroring
lag reports `+Inf`: a rule cannot watch a series that only appears once the
thing it warns about has happened.

**11. `thermocline_tier_versions_differ` at 1 for longer than an upgrade
takes. Ticket.** The proxy reads both tiers' versions again every
`router.version_recheck` (five minutes) and sets this while they run different
releases or feature compatibility versions. That is expected in the middle of a
rolling upgrade, so no rule pages on it. Left standing, it is a query using
something new failing against the archive once its documents age out of the
fast tier. Finish the upgrade and restart the daemons. See
[limitations](limitations.md).

```yaml
groups:
  - name: thermocline
    rules:
      - alert: ThermoclinePanic
        expr: increase(thermocline_panics_total[5m]) > 0
        labels: {severity: page}
        annotations:
          summary: "the router recovered a panic; there is a stack in its log"
      - alert: ThermoclineStaleRead
        expr: increase(thermocline_stale_reads_total[5m]) > 0
        labels: {severity: page}
        annotations:
          summary: "an archive read was answered before mirroring caught up"
      - alert: ThermoclineStaleRefusal
        expr: increase(thermocline_stale_refusals_total[5m]) > 0
        labels: {severity: page}
        annotations:
          summary: "reads or writes were refused because mirroring had not caught up within router.archive_wait; applications saw errors"
      - alert: ThermoclineMirroringNearArchiveWait
        expr: thermocline_mirroring_lag_seconds > 0.5 * thermocline_archive_wait_seconds
        for: 1m
        labels: {severity: warn}
        annotations:
          summary: "mirroring lag is past half of router.archive_wait; reads that fall through to the archive are about to be refused"
      - alert: ThermoclineClusterTimeBehind
        expr: thermocline_mirroring_cluster_time_behind_seconds > 0
        for: 2m
        labels: {severity: warn}
        annotations:
          summary: "the feeder has not covered cluster time this router already handed a client, which is the bar a fall-through read has to clear"
      - alert: ThermoclineMirroringBehind
        expr: thermocline_mirroring_lag_seconds > 600
        for: 5m
        labels: {severity: page}
        annotations:
          summary: "mirroring is far enough behind that eviction has stopped"
      - alert: ThermoclineDaemonStopped
        expr: thermocline_daemon_seconds_since_pass{daemon!="warmer"} > 600
        labels: {severity: page}
        annotations:
          summary: "{{ $labels.daemon }} has not finished a pass in ten minutes"
      - alert: ThermoclineWarmerStopped
        expr: thermocline_daemon_seconds_since_pass{daemon="warmer"} > 7800
        labels: {severity: ticket}
        annotations:
          summary: "the warmer has not finished a run in over two hours; cline-warmer.timer runs it hourly"
      - alert: ThermoclineEvictionHeld
        expr: thermocline_eviction_paused_seconds > 3600
        labels: {severity: ticket}
        annotations:
          summary: "eviction has been held by an operator for an hour; the fast tier is filling up and cline resume is what ends it"
      - alert: ThermoclineRefusalsRising
        expr: increase(thermocline_refused_total[15m]) > 10
        labels: {severity: ticket}
        annotations:
          summary: "the router is refusing commands; the log says why"
      - alert: ThermoclineClockBehind
        expr: thermocline_daemon_gauge{gauge="clock_skew_seconds"} < -60
        for: 5m
        labels: {severity: ticket}
        annotations:
          summary: "{{ $labels.daemon }}'s clock is behind the archive's; the windows differ from the configuration"
      - alert: ThermoclineClockAhead
        expr: thermocline_daemon_gauge{gauge="clock_skew_seconds"} > 60
        for: 5m
        labels: {severity: ticket}
        annotations:
          summary: "{{ $labels.daemon }}'s clock is ahead of the archive's; the windows differ from the configuration"
      - alert: ThermoclineDaemonMissing
        # One per daemon you run: absent() needs the label spelled out, and an
        # evictor nobody configured is not a fault. This is what a daemon that
        # has never started looks like, where seconds_since_pass has nothing to
        # compare.
        expr: absent(thermocline_daemon_seconds_since_pass{daemon="evictor"})
        for: 10m
        labels: {severity: page}
        annotations:
          summary: "the evictor has never reported; check whether it is running at all"
      - alert: ThermoclineRouterDown
        expr: up{job="thermocline"} == 0
        for: 2m
        labels: {severity: page}
        annotations:
          summary: "the router is not answering its metrics endpoint"
      - alert: ThermoclineAnsweringWithoutTheArchive
        # Only ever fires where router.claim_grace is set. Reads are being
        # answered from a claim that cannot be checked: correct if the archive
        # is down, short if only this router is cut off from it.
        expr: increase(thermocline_claim_grace_reads_total[5m]) > 0
        labels: {severity: page}
        annotations:
          summary: "the router is answering from an unverifiable completeness claim; is the archive down, or is the router partitioned?"
      - alert: ThermoclineUnmirrorableDocument
        # The archive refused a document the fast tier accepted, and the feeder
        # gave it up rather than retrying it for ever, because no retry of that
        # document can succeed. Each one is a document the archive will never
        # hold while the fast tier does, so the evictor will never remove it and
        # a read that falls through will never find it. It was an ERROR in the
        # feeder's log and nothing else until the feeder started publishing its
        # counters.
        expr: increase(thermocline_daemon_documents_total{outcome="unmirrorable"}[15m]) > 0
        labels: {severity: page}
        annotations:
          summary: "the archive refused a document the fast tier holds; see the feeder's log for which and why"
      - alert: ThermoclineArchiveNotSuperset
        # The state the alert above reports the start of. A document the archive
        # refused is one the fast tier holds and the archive never will, so the
        # archive stops being the superset every fall-through read depends on,
        # and the router refuses those reads rather than answering them short.
        # The counter above is an increase and goes quiet; this stays up for as
        # long as the deployment is in that condition, which is the whole time
        # an application is seeing those refusals.
        expr: thermocline_not_superset_namespaces > 0
        labels: {severity: page}
        annotations:
          summary: "reads of {{ $value }} namespace(s) are being refused: the archive is missing documents the fast tier holds; cline preflight lists them"
      - alert: ThermoclineMemberNotReadable
        # A member of the fast tier is in the set and refusing reads, which is
        # what a resync, an initial sync or a maintenance window looks like from
        # the router. Reads are being answered by the remaining members, so
        # nothing is wrong with the answers; what is wrong is that the load is
        # not spread the way the deployment was sized for. Only ever fires where
        # router.terminate_auth is on, since that is where read preference is
        # honoured at all.
        expr: increase(thermocline_secondary_reads_moved_total[10m]) > 0
        labels: {severity: ticket}
        annotations:
          summary: "a fast tier member is in the set and not readable; reads that asked for a secondary are going to the primary"
      - alert: ThermoclineUnguardedOrUnauthorized
        expr: increase(thermocline_unauthorized_total[15m]) > 0
          or increase(thermocline_unreadable_total[15m]) > 0
        labels: {severity: ticket}
        annotations:
          summary: "a client read what it may not, or sent what could not be inspected"
```

**These rules are extracted from this file and run**, by `test/testalerts.sh`,
against a real Prometheus scraping a real proxy. They were written down and
never executed until 2026-09-03, which is a strange thing to leave unproved: a
rule that does not fire is indistinguishable from a system with nothing wrong.

**Eight of the sixteen are driven to `firing` against a real state**, not just
loaded: a stale read, a feeder that is not running, the archive refusing a
document the fast tier holds (which fires two rules of deliberately different
shapes, an increase that reports the moment and a gauge that stays up while the
condition lasts), a stream of refusals in a quarter of an hour, an operator's
hold on eviction left for an hour, a daemon that has not finished a pass in ten
minutes, and the proxy being down. Each of those also has to go back to quiet when the state is
put right, because a rule that never clears is a rule somebody silences.

It checks the three ways they fail quietly. `promtool` rejects a typo. A metric
this file names and the exporter does not is reported by name, which is the
drift that matters and the one `promtool` cannot see: a renamed counter is
valid PromQL that never matches anything. And with the proxy stopped,
`ThermoclineRouterDown` has to actually reach `firing`, while
`ThermoclinePanic` has to stay quiet, because two rules that both fire on
everything are worth as much as neither.

Two things are deliberately **not** alerts. `copied_up_total` rising means the
eviction boundary is cut deeper than the application reads, which is a tuning
conversation rather than an incident. And `duplicate_keys_total` counts writes
refused for duplicating an archived key, which for an application that relies on
`E11000` is ordinary behaviour working correctly.
