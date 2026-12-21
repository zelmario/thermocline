// Package router puts one address in front of both tiers.
//
// It speaks the MongoDB wire protocol and presents itself as a mongos, so
// drivers connect to it exactly as they connect to a database today and no
// application changes are needed.
//
// Almost everything is forwarded to the fast tier untouched. The router only
// acts on a miss: a read that found nothing, or a write that matched nothing,
// where the document may still be in the archive. Those are the two cases where
// the fast tier's answer is wrong rather than merely incomplete.
package router

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/zelmario/thermocline/internal/authn"
	"github.com/zelmario/thermocline/internal/authz"
	"github.com/zelmario/thermocline/internal/cache"
	"github.com/zelmario/thermocline/internal/checkpoint"
	"github.com/zelmario/thermocline/internal/config"
	"github.com/zelmario/thermocline/internal/livecache"
	"github.com/zelmario/thermocline/internal/meta"
	"github.com/zelmario/thermocline/internal/primarywatch"
	"github.com/zelmario/thermocline/internal/promote"
	"github.com/zelmario/thermocline/internal/watermark"
	"github.com/zelmario/thermocline/internal/wire"
)

// Router accepts client connections and routes them between the tiers.
type Router struct {
	cfg config.RouterConfig
	// missed remembers recent point-read misses, for copy_up_reads: repeated.
	missed missMemory
	// archiveReads holds a slot for every application read in flight to the
	// archive, when router.archive_read_concurrency bounds them. See
	// acquireArchiveRead.
	archiveReads chan struct{}
	hot          *mongo.Client
	cold         *mongo.Client
	marks        *watermark.Store
	// claimLoadForTest replaces marks.Load in readClaim's tests.
	claimLoadForTest func(context.Context, string) (watermark.Mark, error)
	log              *slog.Logger

	// olderArchive holds the two releases when the archive is behind the fast
	// tier: a router started with allow_version_skew, or one whose archive was
	// found behind by watchTierVersions. It is read on an error path to explain
	// what the archive refused. See archiveDialectNote.
	olderArchive atomic.Pointer[releaseGap]

	// primary is the fast tier address raw connections are proxied to. It is
	// re-resolved after a failure, so a failover is survivable.
	primaryMu sync.RWMutex
	primary   string
	// members is every node of the fast tier, so a read asking for a secondary
	// can be sent to one.
	members []string
	// primaryRefused records that a member answered "not primary" and that no
	// lookup since has found one. It exists because a dial cannot tell: a
	// member that steps down stays up and keeps accepting connections, so the
	// pinned address is reachable and wrong at the same time.
	primaryRefused bool
	// refusedBy holds each member that refused, and when. For as long as a
	// step-down can last, a lookup naming one of them again is a view that has
	// not heard yet rather than an answer. See refreshPrimary. One per member
	// rather than one in all, because a late refusal from a member the router
	// had already left would otherwise overwrite the pinned member's own.
	refusedBy map[string]time.Time
	// avoidUntil keeps a member out of the secondary rotation until an instant,
	// because it answered a read saying it is neither primary nor secondary.
	avoidMu    sync.Mutex
	avoidUntil map[string]time.Time
	// fastOnlyIndexes remembers which indexes this router has already said are
	// on the fast tier alone, so a client that rebuilds one produces one line.
	fastOnlyMu      sync.Mutex
	fastOnlyIndexes map[string]bool
	// dimSaid remembers which namespaces have been reported for a claim made in
	// a field they no longer age by, so a config left that way does not fill the
	// log on every claim read.
	dimSaidMu sync.Mutex
	dimSaid   map[string]string
	// primaryProbeAt throttles re-resolving after a refusal. Every command in
	// flight when a primary steps down comes back refused the same way, and one
	// lookup answers all of them. primaryProbing is non-nil while one is
	// running and is closed when it finishes, so a refusal can wait for the
	// answer instead of racing the client's reconnect to it.
	primaryProbeMu sync.Mutex
	primaryProbeAt time.Time
	primaryProbing chan struct{}

	// pools hold authenticated connections per member, which only became
	// possible once authentication stopped being the client's.
	poolMu sync.Mutex
	pools  map[string]*upstreamPool
	rr     uint64

	// hello is the fast tier's own handshake reply, kept so a client handshake
	// can be answered here rather than forwarded on a shared connection.
	hello atomic.Value

	// creds and grants are how the router decides who a client is and what it
	// may do, once it terminates authentication rather than proxying it. Both
	// read from the fast tier, which is where the users are.
	creds  *authn.Source
	grants *authz.Source

	// authDisabled is set once the fast tier is seen running without access
	// control, so proxiedGate stops asking. See authIsOff.
	authDisabled atomic.Bool

	// checkpoints reads how far mirroring has got, so a read served from the
	// archive can wait for it rather than answer from behind.
	checkpoints *checkpoint.Store
	positions   *checkpoint.Positions
	ckptCache   checkpointCache
	// archivePrimary is when the archive last had no primary, so a wait that
	// runs out can tell a stopped feeder from one an election silenced. Nil
	// unless WatchArchivePrimary was called, which reads as never.
	archivePrimary *PrimaryWatch
	// fastPrimary is the fast tier client's view of its primary. See
	// fastPrimaryElected. Nil bounds nothing.
	fastPrimary *primarywatch.Watch
	// posLive watches the published position move, which is how this decides
	// whether the feeder is still running. It is a watcher rather than a
	// reading because the alternative compares this host's clock against the
	// feeder's, and getting that wrong turns the freshness barrier off.
	posLive checkpoint.Liveness
	// clock is how far this host's clock is ahead of the archive's, as last
	// measured. The feeder publishes the same reading about itself, and the two
	// together are what make the freshness barrier's wall-clock comparison mean
	// anything across hosts. See caughtUp.
	clock struct {
		mu        sync.Mutex
		skew      time.Duration
		at        time.Time // when the last reading was attempted
		known     bool
		measuring bool
	}
	// seenOpTime is the newest cluster time the fast tier has reported, packed
	// so it fits an atomic. A read falling through to the archive waits for
	// mirroring to reach it. See freshness.go for why a cluster time and not a
	// clock.
	seenOpTime atomic.Uint64
	// pointSpecScores holds, per namespace, how its recent point reads went.
	// See specScore.
	pointSpecScores sync.Map
	// pointLines holds, per namespace, the _id below which its point reads
	// miss. See pointline.go.
	pointLines sync.Map
	// mergeSpecScores is the same for sorted reads that end up merged. See
	// mergeScore.
	mergeSpecScores sync.Map
	// mergeShapes counts the shapes in mergeSpecScores. See maxMergeShapes.
	mergeShapes atomic.Int64

	wmCache  watermarkCache
	idxCache indexCache
	brackets bracketCache
	// reporting says this router was made to survey a deployment rather than
	// to serve it, which is what `cline preflight` does. The only difference is
	// how long a list in a warning may be: see listFor.
	reporting bool

	// unmirrored is the set of namespaces the archive is not a superset of,
	// because it refused a document the fast tier holds. See superset.go.
	unmirrored unmirroredCache

	// warnedKillCursor keeps the privilege warning in superseded.go to one per
	// router, since the condition does not change while it runs.
	warnedKillCursor atomic.Bool
	// hintCache holds each namespace's sparse and partial indexes, the ones
	// whose hint decides which documents are looked at rather than how. See
	// hint.go.
	hintCache hintCache
	// indexer gives the fast tier the archive's indexes the first time a
	// document is copied up into a namespace. A copy-up is the other way the
	// fast tier gains documents, and the only way for a namespace no warmer
	// rule covers. See promote/indexes.go.
	indexer *promote.Indexer
	// resBatch shares the archive round trip among concurrent copy-ups'
	// residency holds. See resbatch.go.
	resBatch     *residencyBatcher
	resBatchOnce sync.Once
	// resBatchW1 is the same for copy-ups made in a registered session, at
	// w:1. See sessionResidencyWriter.
	resBatchW1     *residencyBatcher
	resBatchW1Once sync.Once
	// sessions says which sessions are this system's own, so the sieve knows
	// a warm by the session it was inserted in. See meta.Sessions.
	sessions *meta.SessionRegister
	// copyUps lends the registered sessions copy-up inserts are made in, so
	// the feeder and the sieve know them by their lsid. See copyUpInSession.
	copyUps *meta.SessionPool

	// conns is every live client connection, so a stop can end the ones that
	// are idle instead of waiting on a read that will never return.
	connsMu   sync.Mutex
	conns     map[*conn]struct{}
	collCache collationCache
	viewCache viewCache
	// viewMatch remembers whether the archive's copy of a view is defined the
	// way the fast tier's is, which decides whether a view read the fast tier
	// cannot answer can be sent there instead of refused.
	viewMatch viewMatchCache

	// changeStreams are the client cursors whose events need this system's own
	// housekeeping filtered out of them.
	changeStreams changeStreamRegistry
	cursors       cursorRegistry
	// tiered are the client cursors the fast tier was allowed to answer because
	// a completeness claim covered them, remembered with the claim itself so a
	// getMore can be refused once it no longer does. See tieredcursor.go.
	tiered tieredCursors

	// cache holds answers for as long as each query has been observed to keep
	// giving the same one. Nil unless router.cache.enabled. See querycache.go.
	// live is the live cache, nil unless router.live_cache.enabled. See
	// livecache.go.
	live *livecache.Cache
	// touches answers the oplog check of a merged or unwaited read from
	// memory. See touched.go.
	touches *touchTracker
	// liveVerify is router.live_cache.verify_log, nil when off. See
	// liveverify.go.
	liveVerify *liveVerifier
	// liveStream is the client the live cache reads its change stream
	// through, hot unless router.live_cache.stream_from says otherwise. See
	// WithLiveStream.
	liveStream *mongo.Client
	cache      *cache.Cache

	// advisor watches every read and works out which queries would be worth
	// caching and for how long. It runs whether or not the cache does, because
	// the recommendation is what a decision to turn caching on should be made
	// from. See package cache.
	advisor *cache.Advisor
	// advisorEvery is the share of reads the advisor observes, one parameter
	// set in every advisorEvery: advisorSample with the cache off, 1 (or 0,
	// the same) with it on, when every read is looked up anyway.
	advisorEvery uint64

	// nextConnID names connections, which is the identity a cached answer is
	// keyed by while authentication is proxied.
	nextConnID atomic.Uint64

	// watching is whether the cache's change stream is currently open. False
	// means the cache is back to its learned TTL alone as the bound on a write
	// this router did not make, which the dashboard says out loud.
	watching atomic.Bool
	addr     atomic.Value
	Stats    Stats

	// Metrics times commands by how they were served, which is what turns the
	// counters into a picture of what the fast tier is actually saving.
	Metrics *Metrics

	// staleSaidAt bounds how often the freshness barrier writes to the log, as
	// unix nanoseconds, and staleSuppressed counts the stale reads that went
	// unlogged since it last did. See noteStaleRead.
	staleSaidAt     atomic.Int64
	staleSuppressed atomic.Int64

	// failoverEndedAt is when this router last ended a client connection after
	// a failover refusal, as unix nanoseconds. See holdHelloAfterFailover.
	failoverEndedAt atomic.Int64

	// parked are the upstreams of connections ended for a failover, kept for
	// the cursors on them. See parked.go.
	parked parkedSet
	// issued is every cursor this process has handed a client. See issued.go.
	issued issuedCursors

	// inv is what each tier is holding, refreshed on a timer.
	inv     inventoryCache
	started time.Time
}

// Addr returns the address the router is listening on, once it is. Empty until
// then. Useful for tests that bind port zero and need to find out where they
// landed.
func (r *Router) Addr() string {
	if v, ok := r.addr.Load().(string); ok {
		return v
	}
	return ""
}

// Stats counts what the router did. Every one of these is a number an operator
// needs: copy-up rate says whether the boundary is cut too deep, and incomplete
// says whether queries are being answered from a tier that cannot answer them.
type Stats struct {
	Commands    atomic.Int64
	ReadMisses  atomic.Int64
	WriteMisses atomic.Int64
	// CopiedUpAhead counts updates by _id whose document was copied up before
	// they were sent, and CopyUpAheadWasted those of them the fast tier
	// already held or nobody held. See copyupahead.go.
	CopiedUpAhead     atomic.Int64
	CopyUpAheadWasted atomic.Int64
	CopiedUp          atomic.Int64
	Incomplete        atomic.Int64
	// NewestFirst counts reads for the newest N that the fast tier proved it
	// could answer from its own reply. Each one is an archive round trip that
	// did not happen. See newestfirst.go.
	NewestFirst atomic.Int64
	// PointReadsUnwaited counts reads by _id answered from the archive
	// without the freshness wait, because the fast tier's oplog showed no
	// delete of that document waiting to be mirrored. See pointfresh.go.
	PointReadsUnwaited atomic.Int64
	// PointWaitNoWindow, PointWaitNotClear and PointWaitArchiveErr count the
	// reads by _id that went on to the full freshness wait, by why: the
	// feeder's position or this router's cluster time was not known, the
	// oplog check did not clear the document, or the archive's read failed or
	// left a cursor open. Under strict freshness these are the reads a feeder
	// that falls behind turns into errors. See pointfresh.go.
	PointWaitNoWindow   atomic.Int64
	PointWaitNotClear   atomic.Int64
	PointWaitArchiveErr atomic.Int64
	// PointReadsSpeculated counts point reads whose archive read was started
	// beside the fast tier's, PointSpecUsed those that answered from it, and
	// PointSpecWasted those it did not: the fast tier held the document, the
	// archive did not, or the oplog check did not clear it. See pointspec.go.
	PointReadsSpeculated atomic.Int64
	PointSpecUsed        atomic.Int64
	PointSpecWasted      atomic.Int64
	// MergesSpeculated counts merged reads whose archive half was asked as
	// the command arrived, and MergesSpecUsed those that were answered with
	// it. See mergespec.go.
	MergesSpeculated atomic.Int64
	MergesSpecUsed   atomic.Int64
	// OplogChecksInMemory, OplogChecksTail and OplogChecksQueried count the
	// oplog checks of merged and unwaited reads answered from the tracker's
	// memory, from memory plus the oplog entries its stream had not reached,
	// and from the oplog alone. See touched.go.
	OplogChecksInMemory, OplogChecksTail, OplogChecksQueried atomic.Int64
	// OplogChecksWaited counts the checks answered from memory after waiting
	// for the tracker to reach the window's end. See touchReachWait.
	OplogChecksWaited atomic.Int64
	// TailChecksSpared counts the tail reads a merged read started and did
	// not send, because the stream reached the window's end within
	// touchReachWait.
	TailChecksSpared atomic.Int64
	// ArchiveReadsQueued counts application reads that waited for a slot
	// under router.archive_read_concurrency, and ArchiveReadQueueNanos the
	// time they waited in all. See acquireArchiveRead.
	ArchiveReadsQueued, ArchiveReadQueueNanos atomic.Int64
	// PrivilegesRemembered counts guarded writes judged on privileges asked
	// for less than router.privileges_ttl before, without a round trip.
	PrivilegesRemembered atomic.Int64
	// ArchiveSecondaryReads counts point reads answered by a secondary of the
	// archive, and ArchiveSecondaryFallbacks those a secondary could not
	// answer, which went to the primary instead. See archivePointCommand.
	ArchiveSecondaryReads, ArchiveSecondaryFallbacks atomic.Int64
	// FamClaimed counts sorted findAndModifys whose document the archive named
	// inside the fast tier's claim, so neither held nor copied up. See
	// guardSortedFindAndModify.
	FamClaimed atomic.Int64
	// MergedReads counts reads the fast tier could not prove complete that
	// were answered by merging its answer with the archive's instead of
	// waiting for mirroring, and MergeFallbacks those the oplog sent back to
	// the wait. See mergedread.go.
	MergedReads, MergeFallbacks atomic.Int64
	// MergeFastRereads counts merged reads whose fast tier half was asked
	// again in one batch, the client's first batch holding only part of it.
	MergeFastRereads atomic.Int64
	// WideBatches counts finds the fast tier was asked for their whole limit
	// in one batch, and NarrowedBatches those of them handed to the client
	// cut to the first batch it asked for. See widebatch.go.
	WideBatches     atomic.Int64
	NarrowedBatches atomic.Int64
	// TierVersionsDiffer is 1 while the last recheck found the tiers on
	// different releases or feature compatibility versions. A state rather than
	// a count. See watchTierVersions.
	TierVersionsDiffer atomic.Int64
	// MergeIDsUnchecked counts documents the archive returned to a merged
	// read asked ahead that the oplog was not asked about, because the merge
	// takes the fast tier's copy or drops them. See takeMergeSpec.
	MergeIDsUnchecked atomic.Int64
	// MergeArchivedDropped counts archived copies a merged read asked ahead
	// left out because the fast tier updated the document in the window. See
	// dropUpdated.
	MergeArchivedDropped atomic.Int64
	// SupersededCursors counts fast tier cursors closed because the archive's
	// answer replaced the one they belonged to. See superseded.go.
	SupersededCursors atomic.Int64
	// Panics counts connections closed by a recovered panic. Any value above
	// zero is a defect, and the stack is in the log beside it. See serve.
	Panics  atomic.Int64
	Refused atomic.Int64
	// ConnectionsRefused counts client connections closed as they were
	// accepted, because router.max_connections were already open.
	ConnectionsRefused atomic.Int64
	Archived           atomic.Int64
	TxnReplays         atomic.Int64
	WarmedForTxn       atomic.Int64
	DuplicateKeys      atomic.Int64
	ChangeStreams      atomic.Int64
	Unauthorized       atomic.Int64
	// FailoverReplays counts commands re-sent after the fast tier changed
	// primary underneath them. Any value above zero is an election the clients
	// did not have to see.
	FailoverReplays atomic.Int64
	// FailoverSiblingsClosed counts idle client connections closed because the
	// member their proxied upstream went to stopped being primary. See
	// closeIdleSiblings.
	FailoverSiblingsClosed atomic.Int64
	// CursorsFoundParked counts getMores continued on the member that made
	// their cursor after it stopped being primary. See parked.go.
	CursorsFoundParked atomic.Int64
	// SecondaryReads counts reads that asked for a secondary and were sent to
	// one. Together with PrimaryOnlyReads it says how much of the read load
	// actually moved off the primary, which is the only way to tell the feature
	// working from the feature configured.
	SecondaryReads atomic.Int64
	// PrimaryOnlyReads counts reads that asked for a secondary and were served
	// by the primary anyway. See readpref.go for why that cannot be honoured.
	PrimaryOnlyReads atomic.Int64
	// SecondaryReadsMoved counts reads a secondary refused and the primary then
	// answered. Any value above zero means a member of the fast tier is in the
	// set but not readable, which is what a resync or a maintenance window
	// looks like from here. See secondaryread.go.
	SecondaryReadsMoved atomic.Int64
	Unreadable          atomic.Int64
	EventsHidden        atomic.Int64
	// StreamsResumed counts change stream getMores on a cursor this router
	// never opened, told to resume. See unregisteredStream.
	StreamsResumed atomic.Int64
	// ForeignCursors counts getMores refused because this process never
	// handed out the cursor they name. See issued.go.
	ForeignCursors atomic.Int64
	StaleReads     atomic.Int64
	// StaleRefusals counts reads and writes refused under router.freshness:
	// strict because mirroring had not caught up, the default's counterpart
	// of StaleReads. They are in Refused too, which mixes them with every
	// refusal made on purpose, so a feeder falling behind under the default
	// had nothing of its own to alert on. See refuseStale.
	StaleRefusals atomic.Int64
	// ClaimGraceReads counts reads answered from a completeness claim the
	// router could not re-read, which router.claim_grace allowed. Any value
	// above zero means the archive was unreachable and this router answered
	// anyway. See completeness.
	ClaimGraceReads atomic.Int64
	// ClaimReads counts reads of a completeness claim from the archive, and
	// ClaimReadsShared the readers that waited on one already in flight or
	// found one renewing it. See completenessClaim.
	ClaimReads       atomic.Int64
	ClaimReadsShared atomic.Int64
	// IDChecksSkipped counts inserted _ids not asked of the archive because
	// they lie above the namespace's _id ceiling. See watermark.IDCeiling.
	IDChecksSkipped atomic.Int64
	// LiveFillsFastOnly counts live cache fills of a grouping or count on a
	// tiered namespace whose filter lies inside the fast tier's claim, so the
	// archive was not read for them. See liveArchive.
	LiveFillsFastOnly atomic.Int64
	ClientsOpen       atomic.Int64
	ClientsTotal      atomic.Int64
}

// New builds a Router. It does not listen or connect.
func New(hot, cold *mongo.Client, cfg config.RouterConfig, log *slog.Logger) *Router {
	var archiveReads chan struct{}
	if cfg.ArchiveReadConcurrency > 0 {
		archiveReads = make(chan struct{}, cfg.ArchiveReadConcurrency)
	}
	return &Router{
		archiveReads: archiveReads,
		cfg:          cfg,
		hot:          hot,
		cold:         cold,
		marks:        watermark.New(cold),
		checkpoints:  checkpoint.New(cold),
		positions:    checkpoint.NewPositions(cold),
		indexer:      promote.NewIndexer(hot, cold, log),
		sessions:     meta.NewSessionRegister(hot),
		copyUps: meta.NewSessionPool(hot, "copyup", copyUpSessions, writeconcern.W1(), func() {
			log.Warn("could not learn a copy-up session's uid, registering it by id alone",
				"effect", "another user who opens a session with the same id has its inserts "+
					"treated as copy-ups and not mirrored")
		}),
		log:     log,
		Metrics: NewMetrics(metricsWindow),
		started: time.Now(),
		// Short on purpose. Both are on the path of authenticating and of every
		// command, so they have to be cached, and a revoked role or a changed
		// password has to take effect while somebody still cares.
		creds:  authn.New(hot, 30*time.Second),
		grants: authz.New(hot, 30*time.Second),
	}
}

// Listen serves until ctx is cancelled.
// enableCache builds the query cache when the configuration asks for one.
func (r *Router) enableCache() {
	// The advisor runs by default, whether or not anything is cached: it
	// answers "what would caching be worth here", which is the question a
	// decision to turn the cache on should be made from. router.cache.measure
	// turns even that off.
	//
	// What it costs, measured rather than described as a hash and a table:
	// on plgm's reads by _id it was 7% of the proxy's CPU, the shape alone
	// 3.1us, 976 bytes and 27 allocations a read. The shape is now built
	// without them, 2.0us and 4 allocations on the shape BenchmarkShape
	// builds. Only on find, count, distinct and aggregate. Worth knowing
	// before turning it off: the number it buys is what makes the decision to
	// enable the cache something other than a guess.
	if r.cfg.Cache.Measuring() {
		r.advisor = cache.NewAdvisor(r.cfg.Cache.MaxQueries, maxParamsPerShape, r.cfg.Cache.MaxTTL.D())
	}

	if !r.cfg.Cache.Enabled {
		// With nothing cached, the advisor only answers "would it be worth
		// it", and one parameter set in advisorSample answers that. See
		// cache.Sampled.
		if r.advisor != nil {
			r.advisorEvery = advisorSample
			r.advisor.SampleEvery(advisorSample)
		}
		if r.advisor == nil {
			r.log.Info("query cache off, and not measuring either",
				"note", "set router.cache.measure to have it say what caching would be worth")
		} else {
			r.log.Info("query cache off, still measuring",
				"note", "run `cline cache` to see which queries would be worth caching and for how long")
		}
		return
	}
	r.cache = cache.NewWithBytes(r.cfg.Cache.MaxQueries, r.cfg.Cache.MaxBytes, r.cfg.Cache.MaxTTL.D())
	// A ceiling below the floor is a cache that is on and holds nothing, and it
	// would say so nowhere. The same shape as an operator setting max_bytes too
	// low, which is written up beside the cache metrics in promexport_test.go:
	// the configuration is accepted, the feature reports itself as on, and the
	// hit rate is zero for a reason no number names.
	if ttl := r.cfg.Cache.MaxTTL.D(); ttl > 0 && ttl < cache.MinTTL {
		r.log.Warn("router.cache.max_ttl is below the shortest life worth storing an answer for",
			"max_ttl", ttl, "floor", cache.MinTTL,
			"effect", "every learned TTL is capped below the floor, so nothing is ever stored and "+
				"the cache reports itself on while holding nothing",
			"action", "raise max_ttl above "+cache.MinTTL.String()+", or turn the cache off and "+
				"leave router.cache.measure on to see what caching would be worth")
	}
	r.log.Info("query cache on",
		"max_queries", r.cfg.Cache.MaxQueries,
		"max_ttl", r.cfg.Cache.MaxTTL.D(),
		"max_bytes", r.cfg.Cache.MaxBytes,
		"note", "each query is cached for a little less than it has been observed to stay the same")
}

// maxParamsPerShape bounds how many distinct parameter sets are remembered for
// one query shape. A shape asked with more than this many different values has
// little repetition to exploit, and saying so is the finding.
//
// Fifty rather than two hundred, because this multiplies: the bound on watched
// queries times this is the bound on rows held, and at a thousand shapes the
// larger number is a hundred thousand of them for no more insight.
const maxParamsPerShape = 50

// Survey runs everything a starting router would tell an operator about the
// pair, and writes nothing to either tier.
//
// It exists because those findings were only obtainable by starting a router,
// and a starting router is not read-only: ensureFastTierIndexes builds the
// archive's indexes on the fast tier, mirrorViewsToArchive creates views on the
// archive, and dropLeftoverScratch removes collections. Every one of those is
// right for a router that is about to serve traffic and wrong for a first look
// at a cluster somebody is still deciding about. So pointing this at a
// production pair to find out whether it is suitable meant building indexes on
// it to ask.
//
// The same checks, in the same order, minus those three and the listener. What
// it reports is therefore exactly what a real start would report, which is the
// point: an operator should not have to wonder whether the dry run and the real
// thing look at different things.
//
// The version check is the one that returns an error, because it is the one a
// start refuses on. Everything else is a warning on the logger, which is where
// a router puts them too.
// Reporting marks this router as one whose output a person asked for, which
// lets the warnings name every collection rather than the first twenty.
func (r *Router) Reporting() *Router {
	r.reporting = true
	return r
}

func (r *Router) Survey(ctx context.Context) error {
	if err := r.refreshPrimary(ctx); err != nil {
		return err
	}
	if err := r.checkTierVersions(ctx); err != nil {
		return err
	}
	r.warnAboutMissingWatermarks(ctx)
	r.warnAboutStrandedCollections(ctx)
	r.warnAboutUnarchivedCollections(ctx)
	r.warnAboutPartlyStrandedCollections(ctx)
	r.warnAboutArchiveWithoutHistory(ctx)
	r.warnAboutMissingUsers(ctx)
	r.warnAboutMissingRoles(ctx)
	r.warnAboutDefaultConcerns(ctx)
	r.warnAboutReadDeadlines(ctx)
	r.warnAboutOptionDrift(ctx)
	r.warnAboutClocks(ctx)
	// Last here, first in Listen's ordering terms: it reads one index listing
	// per tiered namespace and a start defers it behind the listener for that
	// reason. Nothing is waiting on this one, so it runs inline.
	//
	// It reads the fast tier's own unique indexes, and a real start would have
	// built any the archive has and it lacks a moment earlier. So on an
	// adoption this says "nothing has claimed these" about indexes that do not
	// exist on the fast tier yet yet will the moment a router starts, which is
	// the honest answer to "what is true now" and is worth knowing beside the
	// index report above it.
	r.warnAboutUnclaimedUniqueKeys(ctx)
	// And the other direction, which is where a rebuilt fast tier lands: claims
	// for a constraint no tier declares any more.
	r.warnAboutStrandedKeyClaims(ctx)
	// And what such a constraint costs when the archive has no index for the
	// question it is asked. Said at creation time in newindex.go, which is once
	// to whoever was reading the log that minute.
	r.warnAboutUniqueIndexesTheArchiveLacks(ctx)
	// And the same for every other index, which costs the reads that fall
	// through rather than the writes.
	r.warnAboutIndexesTheArchiveLacks(ctx)

	// The three writes a start makes, reported rather than made. Together with
	// the checks above this answers the question the command exists for: what
	// will starting a router do to these two clusters?
	r.warnAboutWhatAStartWouldBuild(ctx)
	if dropped := r.dropLeftoverScratch(ctx, true); len(dropped) > 0 {
		r.log.Warn("a router start would remove these from the fast tier",
			"collections", dropped,
			"meaning", "scratch collections a previous router left in the application's own "+
				"database, from an aggregation writing into a tiered collection that was "+
				"interrupted before it could rename its result into place",
			"action", "nothing; they are this system's own litter and hold no application data. "+
				"They are named because a start removing a collection is worth seeing first")
	}
	if carried := r.mirrorViewsToArchive(ctx, true); len(carried) > 0 {
		r.log.Warn("a router start would give the archive these views",
			"views", carried,
			"meaning", "the fast tier has them and the archive does not, and repointing the "+
				"application at the archive is what rollback is, so a view has to exist there too",
			"action", "nothing, if the archive is meant to answer these after a rollback")
	}
	return nil
}

// warnAboutWhatAStartWouldBuild names the tiered collections a router start
// would create on the fast tier, and how many indexes it would build there.
//
// Every other check here reports a state. This one reports an action, and it is
// in a survey because the survey is the one caller that does not take it: a
// real start creates each of these from the archive's options and builds the
// archive's indexes on it before the listener opens.
//
// Without it the survey was quietest about the case it exists for. A tiered
// collection the archive has and the fast tier has never held is the adoption
// shape, and nothing above says a word about it: it is not stranded, because
// something does tier it; and warnAboutOptionDrift skips a collection only one
// tier has on purpose, because by the time a started router reaches it the
// indexer has already created the other side. In a survey the indexer has not
// run, so that reasoning does not hold and the gap was silence.
//
// The unique count is separate because it is the number that costs. A unique
// index build walks both tiers and can refuse, and until something claims those
// keys the constraint is not enforced across the pair at all.
func (r *Router) warnAboutWhatAStartWouldBuild(ctx context.Context) {
	byDB := map[string][]string{}
	for _, ns := range r.tieredNamespaces(ctx) {
		if db, _ := splitNS(ns); db != "" {
			byDB[db] = append(byDB[db], ns)
		}
	}

	var pending []string
	indexes, unique := 0, 0
	for db, nss := range byDB {
		cold, cerr := collectionsIn(ctx, r.cold, db)
		hot, herr := collectionsIn(ctx, r.hot, db)
		if cerr != nil || herr != nil {
			continue
		}
		for _, ns := range nss {
			_, coll := splitNS(ns)
			if cold[coll] != "collection" || hot[coll] != "" {
				continue
			}
			pending = append(pending, ns)
			names, err := uniqueIndexNames(ctx, r.cold, db, coll)
			if err == nil {
				unique += len(names)
			}
			if all, aerr := indexNamesOf(ctx, r.cold, db, coll); aerr == nil {
				indexes += all
			}
		}
	}
	if len(pending) == 0 {
		return
	}
	sort.Strings(pending)
	r.log.Warn("a router start would create these on the fast tier and build their indexes",
		"collections", pending, "indexes", indexes, "unique_indexes", unique,
		"meaning", "this is the adoption shape and it is not an error: the archive carries the "+
			"application's collections and the fast tier has never held them, so a start creates "+
			"each one the way the archive has it and builds the archive's indexes on it before "+
			"the listener opens",
		"cost", "index builds on the fast tier, and a unique one walks both tiers before it is "+
			"accepted; until cline keys --rebuild has claimed their values the constraint is not "+
			"enforced across the pair",
		"action", "nothing, if that is what is wanted; otherwise narrow feeder.namespaces first, "+
			"because this is what a start will do to the fast tier")
}

// indexNamesOf counts one collection's indexes on one tier.
func indexNamesOf(ctx context.Context, client *mongo.Client, db, coll string) (int, error) {
	cur, err := client.Database(db).Collection(coll).Indexes().List(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()
	n := 0
	for cur.Next(ctx) {
		n++
	}
	return n, cur.Err()
}

func (r *Router) Listen(ctx context.Context) error {
	r.enableCache()
	if err := r.refreshPrimary(ctx); err != nil {
		return err
	}
	// Before anything else a start could get wrong: the pair itself has to be
	// one this system can serve. See internal/tierver.
	if err := r.checkTierVersions(ctx); err != nil {
		return err
	}
	r.warnAboutMissingWatermarks(ctx)
	r.warnAboutStrandedCollections(ctx)
	r.warnAboutUnarchivedCollections(ctx)
	r.warnAboutPartlyStrandedCollections(ctx)
	r.warnAboutArchiveWithoutHistory(ctx)
	r.warnAboutMissingUsers(ctx)
	r.warnAboutMissingRoles(ctx)
	r.warnAboutDefaultConcerns(ctx)
	r.warnAboutReadDeadlines(ctx)
	r.warnAboutOptionDrift(ctx)
	r.warnAboutClocks(ctx)
	// And the litter a router that died mid-aggregation leaves in the
	// application's own database. See dropLeftoverScratch.
	r.dropLeftoverScratch(ctx, false)
	// Before the listener opens: a unique index the fast tier is missing is one
	// nothing is enforcing, and the first client to write is what creates the
	// collection there. See ensureFastTierIndexes.
	r.ensureFastTierIndexes(ctx)
	// And the definitions that hold no documents, in the other direction: a view
	// the fast tier has and the archive does not. See mirrorViewsToArchive.
	r.mirrorViewsToArchive(ctx, false)

	// Open one pooled connection before accepting anybody, so the first client's
	// handshake can be answered from the fast tier's own reply. Without it that
	// first handshake has nothing to answer from, falls through to being
	// forwarded, and is refused for carrying a second client metadata document
	// on a connection that has already introduced itself.
	if r.cfg.TerminateAuth {
		p, err := r.poolFor(r.currentPrimary()).get(ctx)
		if err != nil {
			return fmt.Errorf("open the first connection to the fast tier: %w", err)
		}
		p.release()
	}

	ln, err := net.Listen("tcp", r.cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", r.cfg.Listen, err)
	}
	// The address this takes over is one an application already dials, so
	// whatever that connection was has to keep working. See tls.go.
	if ln, err = listenerFor(ln, r.cfg.TLS); err != nil {
		return err
	}
	defer func() { _ = ln.Close() }()
	r.addr.Store(ln.Addr().String())

	r.goSafely("closing the listener on shutdown", func() {
		<-ctx.Done()
		_ = ln.Close()
	})
	r.goSafely("reaping abandoned cursors", func() { r.reapCursors(ctx) })
	r.goSafely("reading both tiers' versions again", func() { r.watchTierVersions(ctx) })
	r.goSafely("stamping index definitions recorded before the archive held their collection",
		func() { r.stampIndexDefsEvery(ctx, time.Minute) })
	// Whether anything has ever claimed the keys the fast tier's unique indexes
	// constrain. On an adoption nothing has, and the constraint is then not
	// enforced against the archive at all: see warnAboutUnclaimedUniqueKeys.
	//
	// After the listener rather than before it, and that is not a preference.
	// It reads one index listing per tiered namespace, and the other startup
	// warnings are per *database*: with 139 tiered namespaces it took a router
	// past the thirty seconds a suite waits for one, so the first write after it
	// got ECONNREFUSED and the check that a write rebuilds a dropped
	// collection failed for want of a router. A diagnostic that delays the
	// listener costs an application its writes, which is worse than anything it
	// can tell an operator.
	//
	// Still after ensureFastTierIndexes, which is what it has to be after: on an
	// adoption the fast tier's copy of the index may only exist because the
	// Indexer has just built it, and that pass is above, before the listener.
	r.goSafely("checking whether the archive's unique keys were ever claimed", func() {
		r.warnAboutUnclaimedUniqueKeys(ctx)
		// The same listings, read the other way round: a claim for an index the
		// fast tier no longer declares. Here rather than in its own goroutine
		// because uniqueIndexes caches, so the second pass costs nothing.
		r.warnAboutStrandedKeyClaims(ctx)
		// And one listing of the archive's indexes per namespace, which is why
		// it is here with them rather than before the listener: this is the
		// same per-namespace cost that delayed a start past the thirty seconds
		// a suite waits, on a deployment with 139 tiered namespaces.
		r.warnAboutUniqueIndexesTheArchiveLacks(ctx)
		// One more listing of each side per namespace, for the indexes the
		// reads that fall through need.
		r.warnAboutIndexesTheArchiveLacks(ctx)
		// And the definitions of every tiered collection's indexes, kept on the
		// archive so a rebuilt fast tier gets them back. Here for the same
		// per-namespace cost, and after the listener for the same reason.
		r.recordAllIndexDefs(ctx)
	})
	// The advisor publishes one last report as it stops, and that write has to
	// finish before this function returns or the process exits out from under
	// it. Started fire-and-forget, it usually won that race on an idle machine
	// and usually lost it on a busy one, which is the worst way for it to
	// behave: what a router learned was kept or dropped depending on how much
	// traffic it had, and the load that makes the advice worth having is the
	// load that lost it.
	adviceDone := make(chan struct{})
	go func() {
		// The close is outside the recovery: whoever waits on this must be
		// released whether the report finished or panicked.
		defer close(adviceDone)
		r.safely("reporting what the cache learned", func() { r.reportAdvice(ctx) })
	}()
	r.goSafely("watching the fast tier for changes this router did not make",
		func() { r.watchFastTier(ctx) })
	r.touches = newTouchTracker()
	r.goSafely("keeping what the fast tier changed, for the oplog check",
		func() { r.followTouches(ctx) })
	if r.cfg.LiveCache.Enabled {
		r.live = livecache.New(r.cfg.LiveCache.MaxBytes)
		r.live.Tiers(r.cfg.Manages, r.liveProve, r.liveMerge)
		r.live.GroupArchive(r.liveArchive)
		r.live.SetMaxStaleness(r.cfg.LiveCache.MaxStaleness.D())
		r.live.TakeTieredPointReads(r.cfg.LiveCache.TieredPointReads)
		if p := r.cfg.LiveCache.VerifyLog; p != "" {
			r.liveVerify = &liveVerifier{path: p}
			r.log.Warn("the live cache is in verify mode: it answers nothing and compares every answer it could have given",
				"verify_log", p)
		}
		stream := r.hot
		if r.liveStream != nil {
			stream = r.liveStream
		}
		r.live.WatchPrimary(r.fastPrimary)
		r.goSafely("keeping the live cache up to date", func() { r.live.Run(ctx, r.hot, stream, r.liveSkip, r.log) })
		r.log.Info("live cache on", "max_bytes", r.cfg.LiveCache.MaxBytes,
			"max_staleness", r.cfg.LiveCache.MaxStaleness.D().String(),
			"stream_from", r.liveStreamFrom(),
			"note", "equality reads are answered from memory, kept up to date from the fast tier's change stream; on a tiered collection only what the fast tier proves")
	}

	r.log.Info("router listening",
		"addr", ln.Addr().String(),
		"fast_tier", r.currentPrimary(),
		"completeness", string(r.cfg.Completeness),
		// Which of the two authentication modes is running, because it decides
		// who enforces authorisation and the line said nothing about it. An
		// operator reading this log could not tell, and the two modes are not
		// the same product: see warnTerminatedAuth.
		"auth", authMode(r.cfg.TerminateAuth),
		// An operator who has just moved an application onto this address needs
		// to know whether it still speaks what the application expects.
		"connections", describeTLS(r.cfg.TLS, r.cfg.HotTLS))
	r.warnTerminatedAuth()

	var wg sync.WaitGroup
	var open atomic.Int64
	var warnedFull time.Time
	for {
		client, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			r.log.Warn("accept failed", "err", err)
			continue
		}
		// Past the cap the connection is closed at once, as mongod closes one
		// past net.maxIncomingConnections, rather than left in the backlog
		// where a client waits out its own timeout without being told. Without
		// a cap, every connection anyone opened was a goroutine, a fast tier
		// connection under proxied auth, and whatever part of a message it had
		// sent, with nothing to stop them adding up to the process's memory.
		if r.overCap(client, open.Load(), &warnedFull) {
			continue
		}
		open.Add(1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer open.Add(-1)
			r.serve(ctx, client)
		}()
	}
	// Nothing new is accepted now. End the connections that are parked on a
	// read, and give whatever is in flight a bounded grace, or wg.Wait below
	// waits for clients that will never speak again.
	idleClosed, cut := r.drainClients(drainGrace)
	if idleClosed > 0 || cut > 0 {
		r.log.Info("closed client connections on shutdown",
			"idle", idleClosed, "still_running", cut,
			"grace", drainGrace.String(),
			"meaning", "an idle connection is closed at once and the client reconnects; one with a "+
				"command in flight is given the grace first, and cut after it")
	}
	wg.Wait()
	r.cursors.closeAll(context.WithoutCancel(ctx))
	// Bounded, because an archive that cannot be reached must not turn a
	// shutdown into a hang. The report is worth a moment and no more.
	select {
	case <-adviceDone:
	case <-time.After(adviceShutdownWait):
		r.log.Warn("gave up waiting for the final cache advice report",
			"waited", adviceShutdownWait.String(),
			"effect", "what this router learned about query shapes is not published")
	}
	return nil
}

// cursorIdle matches the server's own default cursor timeout, so an abandoned
// archive cursor is cleaned up on the same schedule mongod would use.
const cursorIdle = 10 * time.Minute

// cursorTimeout is the fast tier's own cursorTimeoutMillis, when it is longer
// than the default: a deployment that raised it keeps cursors that long, and
// a guard reaped at ten minutes let the getMores after it through unchecked.
func (r *Router) cursorTimeout(ctx context.Context) time.Duration {
	var p struct {
		Millis int64 `bson:"cursorTimeoutMillis"`
	}
	err := r.hot.Database("admin").RunCommand(ctx, bson.D{
		{Key: "getParameter", Value: 1}, {Key: "cursorTimeoutMillis", Value: 1},
	}).Decode(&p)
	if err != nil || time.Duration(p.Millis)*time.Millisecond <= cursorIdle {
		return cursorIdle
	}
	return time.Duration(p.Millis) * time.Millisecond
}

func (r *Router) reapCursors(ctx context.Context) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			cursorIdle := r.cursorTimeout(ctx)
			r.cursors.reapIdle(ctx, cursorIdle)
			// The same sweep, for the registrations that remember which claim
			// authorised a fast tier cursor. A client that walks away from one
			// leaves an entry behind, and mongod reaps its own cursors on a
			// timer too.
			r.tiered.reapIdle(cursorIdle)
			// And change stream events held for a client that never came back
			// for them. See streamheld.go.
			r.changeStreams.reapHeld(cursorIdle)
			// And every cursor handed out, on the longer clock. See issued.go.
			r.issued.reapIdle(issuedIdle)
		}
	}
}

// serve proxies one client connection for its lifetime.
//
// Each client gets its own connection to the fast tier rather than a shared
// pool. Authentication is a stateful conversation bound to a connection, so
// sharing one would mean re-implementing SCRAM here instead of letting the real
// server do it.
func (r *Router) serve(ctx context.Context, client net.Conn) {
	// A panic here takes one client down, not the process.
	//
	// Go kills the whole program for an unrecovered panic in any goroutine, and
	// this one parses whatever a client sends. Without this, a single malformed
	// message, or any defect in a rarely reached branch, would disconnect every
	// other application using this router and stop the proxy. net/http recovers
	// per connection for the same reason.
	//
	// It is not a way to live with panics. The log carries the stack at ERROR
	// and the dashboard counts them, because a panic is a defect that has to be
	// found; what this decides is who pays for it while it is being found.
	//
	// The state a panic could leave behind is this connection's, and it goes
	// with the connection. The shared caches are guarded by mutexes released by
	// defer, or held across nothing that can panic, so unwinding does not leave
	// one locked.
	defer func() {
		if p := recover(); p != nil {
			r.Stats.Panics.Add(1)
			r.log.Error("recovered a panic while serving a client, closing that connection",
				"panic", fmt.Sprint(p),
				"remote", remoteAddr(client),
				"stack", string(debug.Stack()),
				"effect", "this client's connection is closed and it will reconnect; every other "+
					"client is unaffected",
				"action", "this is a defect: report the stack above")
		}
	}()
	defer func() { _ = client.Close() }()
	open := r.Stats.ClientsOpen.Add(1)
	r.Stats.ClientsTotal.Add(1)
	defer r.Stats.ClientsOpen.Add(-1)
	r.warnAboutClientCount(open)

	// One dedicated upstream per client, but only while authentication is
	// proxied. Then the connection carries the client's identity and cannot be
	// anybody else's, so there is nothing to share.
	//
	// With authentication terminated it is borrowed per command from a pool
	// instead, and an idle client holds nothing upstream. See pool.go.
	var upstream net.Conn
	var upstreamAddr string
	if !r.cfg.TerminateAuth {
		var err error
		upstream, upstreamAddr, err = r.dialPrimary(ctx)
		if err != nil {
			r.log.Error("cannot reach the fast tier", "err", err)
			return
		}
	}

	c := &conn{
		r:        r,
		client:   client,
		clientIn: bufio.NewReader(client),
		upstream: upstream,
		dialed:   upstreamAddr,
		log:      r.log,
		id:       r.nextConnID.Add(1),
	}
	// Registered so a shutdown can reach it. Without this a SIGTERM waits on
	// wg.Wait() for goroutines blocked in wire.Read on sockets an application's
	// pool holds open for ever: measured, a router with one idle client was
	// still running 60 seconds after SIGTERM, against one second with none.
	// systemd then waits out TimeoutStopSec and sends SIGKILL, which is the
	// ungraceful stop the rolling upgrade exists to avoid.
	if upstream != nil {
		defer func() {
			// Only one whose last exchange finished: ended after its reply went
			// out, or closed while it waited for the next command. One closed
			// mid-command has a reply left unread on it.
			done := c.closeAfterReply || !c.busy.Load()
			if c.parkOnClose.Load() && done && r.parked.park(upstream, upstreamAddr, c.observedUser, time.Now()) {
				return
			}
			_ = upstream.Close()
		}()
	}
	r.track(c)
	defer r.untrack(c)
	// A borrowed connection goes back when the client goes away, and one still
	// holding an open transaction is closed rather than reused: the transaction
	// is abandoned, and mongod should hear that from the socket rather than wait
	// out its timeout with the connection handed to somebody else.
	defer func() {
		if c.txnOpen {
			c.dropPrimary()
			return
		}
		c.returnPrimary(false)
	}()
	// Connections still holding this client's cursors are closed rather than
	// returned, which is what tells the fast tier to drop the cursors.
	defer c.releasePinned()

	if err := c.pump(ctx); err != nil && !isClosed(err) {
		r.log.Debug("connection ended", "err", err)
	}
}

// track and untrack keep the set of live client connections, so a shutdown can
// close them rather than wait for clients that will never speak again.
func (r *Router) track(c *conn) {
	r.connsMu.Lock()
	if r.conns == nil {
		r.conns = map[*conn]struct{}{}
	}
	r.conns[c] = struct{}{}
	r.connsMu.Unlock()
}

func (r *Router) untrack(c *conn) {
	r.connsMu.Lock()
	delete(r.conns, c)
	r.connsMu.Unlock()
}

// drainClients ends the connections a stop is waiting on.
//
// Idle ones go at once: a client blocked in a read has nothing in flight, and
// closing its socket is what the shutdown warning already promises, that the
// connection closes and the client reconnects. A connection in the middle of a
// command is left alone for a grace, because cutting it there would tear a
// reply in half and leave the application unable to tell whether its write
// applied, which is the one thing worth waiting for.
//
// Returns how many were closed idle and how many were still busy at the end.
func (r *Router) drainClients(grace time.Duration) (idle, cut int) {
	// Closed already, because untrack only happens when the goroutine unwinds
	// and that lags the close. Without this the loop below closes the same
	// connection every 20ms and counts it every time, so the line it logs
	// reports hundreds of idle clients where there was one.
	closed := map[*conn]bool{}
	deadline := time.Now().Add(grace)
	for {
		var busy int
		r.connsMu.Lock()
		for c := range r.conns {
			if closed[c] {
				continue
			}
			if c.busy.Load() {
				busy++
				continue
			}
			_ = c.client.Close()
			closed[c] = true
			idle++
		}
		r.connsMu.Unlock()
		if busy == 0 {
			return idle, cut
		}
		if time.Now().After(deadline) {
			// Whatever is still running has had its grace, and a stop that
			// never ends is worse than a command that ends badly.
			r.connsMu.Lock()
			for c := range r.conns {
				if closed[c] {
					continue
				}
				_ = c.client.Close()
				closed[c] = true
				cut++
			}
			r.connsMu.Unlock()
			return idle, cut
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// drainGrace is how long a stop waits for commands already in flight.
const drainGrace = 5 * time.Second

// conn is one client and its dedicated fast tier connection.
type conn struct {
	// busy is set while a command is being handled, so a stop can tell a
	// connection with something in flight from one blocked on a read.
	busy   atomic.Bool
	r      *Router
	client net.Conn
	// clientIn buffers what the client sends. Read straight from client, a
	// message was two reads, its header and then its body, and every read
	// is a system call: 7% of the proxy's CPU went to reads on plgm's reads
	// by _id. 4KB a connection, which holds a whole point read. pump is its
	// only reader.
	clientIn *bufio.Reader
	upstream net.Conn
	// dialed is the member a proxied connection's own upstream was dialed to.
	// It never changes, because the connection carries the client's identity
	// and cannot be moved. See upstreamMember.
	dialed string
	log    *slog.Logger

	// archivePoint is the _id of the document a point read is about to ask
	// the archive for, set only around that call, so answerFromArchive can ask
	// the oplog instead of waiting. See pointfresh.go.
	archivePoint *bson.RawValue
	// copiedAhead says this command's update had its document copied up
	// before it was sent. See copyupahead.go.
	copiedAhead bool
	// archivedPoint is the document a parallel point read took from the
	// archive and the feeder position its oplog check started at, for the
	// copy-up that follows to use instead of reading it again. See
	// copyUpFrom.
	archivedPoint *archivedRead
	// spec is the archive read a point read started ahead of the fast tier's
	// answer, for answerFromArchive to take. See pointspec.go.
	spec *pointSpec
	// mspec is the same for the archive's half of a merged read. See
	// mergespec.go.
	mspec *mergeSpec
	// wide is this request's find when it went to the fast tier asking for
	// its whole limit in one batch. See widebatch.go.
	wide *wideRead
	// cmdStarted is when the command in flight arrived, for the stage timings
	// of a read whose parts are spread over several functions.
	cmdStarted time.Time

	// cls is how the command in flight was served. Every path that does
	// something other than hand the command to the fast tier sets it, and pump
	// files the timing under it once the reply has gone out.
	cls Class

	// proxKey is the digest of the last authInfo this connection's client was
	// asked for, and proxGrants and proxUsers what it parsed to. proxAt is when
	// that answer came, used for router.privileges_ttl; zero once the
	// connection starts authenticating again. See proxiedGrants.
	proxKey    [32]byte
	proxKeyed  bool
	proxGrants authz.Grants
	proxUsers  []string
	proxAt     time.Time

	// pendingKeys are unique key claims made for the insert now in flight, kept
	// so they can be released if the fast tier rejects it.
	pendingKeys []string

	// txnKeys is what an update inside a transaction left to be checked once
	// the reply is back and the real post-image can be read.
	txnKeys txnKeyCheck

	// rename is a rename of a tiered collection the fast tier has been asked to
	// perform. The archive follows it once the fast tier has said yes, so its
	// own authorization decides whether it happens at all. See ddl.go.
	rename *pendingRename

	// indexDrop is a unique index the fast tier is being asked to drop, held
	// until the reply says whether it did. See finishIndexDrop.
	indexDrop *pendingIndexDrop

	// sendInstead is a command a guard rewrote, forwarded in place of the one
	// the client sent, and csTail the change stream stages it took out of it,
	// for the cursor the reply opens. See splitStreamPipeline.
	sendInstead *wire.Message
	csTail      *streamTail

	// aggAuth are the completeness claims that let the fast tier run the
	// aggregation now in flight, held until the reply says whether it left a
	// cursor open. An aggregation is judged before it runs, unlike a find, so
	// there is nowhere else to carry them. See tieredcursor.go.
	aggAuth []nsClaim

	// observedUser is who the fast tier says this connection is while
	// authentication is proxied, and authPending that an exchange is under
	// way. See observeauth.go.
	observedUser string
	authPending  bool

	// id identifies this connection, which is the identity a cached answer is
	// keyed by while authentication is proxied and the user is unknown here.
	id uint64

	// cacheOf is the key the read in flight will be learned under, set when the
	// cache decided the command was one it could hold. See querycache.go.
	cacheOf cachePending
	// liveAsk and liveWrites are what this command asked of the live cache,
	// settled when its reply goes out. See livecache.go.
	liveAsk    liveProof
	liveWrites []string
	// liveNotes are the writes classified finer than a namespace. See
	// classifyWrite.
	liveNotes []livecache.WriteNote
	// liveCheck is the answer the live cache would have given, compared with
	// the real one when it goes out. See liveverify.go.
	liveCheck *liveCheck

	// auth is the SCRAM conversation in progress, and grants what the finished
	// one established. grants being nil is what "not authenticated" means, and
	// every command is refused until it is not.
	auth        *authConv
	grants      *authz.Grants
	pendingUser string

	// txnOpen records that a transaction is in flight on the borrowed primary
	// connection, which is the one thing that must not move between commands.
	txnOpen bool

	// dirty means an exchange on the borrowed connection did not finish, so it
	// is closed rather than returned to the pool.
	dirty bool

	// closeAfterReply ends this connection once the reply in hand has gone out.
	// See endAfterFailover for what sets it.
	closeAfterReply bool
	// askedCursor is the cursor the getMore being handled names, or 0. See
	// issued.go.
	askedCursor int64
	// parkOnClose keeps this connection's own upstream when it ends, for the
	// cursors on it. Set where a failover ends it. See parked.go.
	parkOnClose atomic.Bool

	// pinned maps a cursor to the pooled connection that owns it. A cursor
	// exists on one node, so its getMore has to go back there.
	pinned map[int64]*pooled

	// lease is the primary connection borrowed for the command in flight, or
	// held across an open transaction. Nil when authentication is proxied,
	// where this connection owns its upstream outright.
	lease *pooled

	// pendingIndexKeys are the unique indexes whose existing keys were claimed
	// for a createIndexes that has not been answered yet, on pendingIndexNS.
	// They go back if the fast tier turns the build down.
	pendingIndexKeys []string
	pendingIndexNS   string

	// warnedReadPref remembers which non-primary read preferences this client
	// has already been warned about, so a reporting client sending the same one
	// on every query gets one line rather than thousands.
	warnedReadPref map[string]bool
	// deadlineSet says startMessageDeadline set one for the message being read.
	deadlineSet bool
}

func (c *conn) pump(ctx context.Context) error {
	if c.clientIn == nil {
		c.clientIn = bufio.NewReader(c.client)
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		// Cleared here rather than at the end of the body, because the body has
		// many ways out and only one way in: false is exactly "parked in the
		// read below", which is what a stop may close.
		c.busy.Store(false)
		msg, err := wire.ReadStarted(c.clientIn, c.startMessageDeadline)
		if err != nil {
			return err
		}
		c.endMessageDeadline()
		c.busy.Store(true)
		c.r.Stats.Commands.Add(1)

		// Nothing should arrive compressed, because the handshake never agrees
		// a compressor: the list is removed from the client's hello and from
		// the reply. A client that compresses anyway is sending something this
		// proxy cannot read, and a command it cannot read is a command with no
		// guard on it.
		//
		// It used to be logged and forwarded. Measured against a client that
		// compressed uninvited: an insert of an _id the archive still held was
		// refused with E11000 when sent plainly, and accepted when sent through
		// zlib, landing on the fast tier for the feeder to mirror over the
		// archived record. That is the compression finding still live, reached
		// by ignoring the negotiation rather than by winning it.
		//
		// So it is refused, and the connection goes with it. The client is told
		// why in an uncompressed reply, which the protocol allows, and the
		// connection ends because there is no way to know whether what follows
		// is readable either. A conforming driver never reaches this.
		if msg.Header.OpCode == wire.OpCompressed {
			c.r.Stats.Unreadable.Add(1)
			c.r.Stats.Refused.Add(1)
			c.log.Error("refused a compressed message and closed the connection",
				"why", "this proxy cannot read OP_COMPRESSED, so no guard could run for it",
				"remedy", "remove compressors from the connection string")
			out, cerr := c.r.commandError(0, msg.Header.RequestID,
				"thermocline: refusing a compressed message. This proxy cannot read OP_COMPRESSED, "+
					"so none of its tiering guards could run for it. The handshake does not agree a "+
					"compressor for exactly this reason; remove compressors from the connection string.")
			if cerr == nil {
				_ = c.send(out)
			}
			return fmt.Errorf("compressed message on a connection that never negotiated one")
		}

		// Checked before anything reads the message, because everything that
		// does reads it recursively, and a document nested millions of levels
		// deep overflowed the stack of whichever guard got there first. That is
		// a fatal error in Go, not a panic, so serve's recover never saw it and
		// the whole router exited, before authentication. See wire.MaxDepth.
		//
		// The frame was read whole, so the connection is still in step and
		// only this message is refused.
		// Only OP_MSG, and OP_QUERY addressed to a command namespace, which is
		// the handshake every driver opens with. Anything else is a message
		// no guard can read: a legacy OP_QUERY on a collection is a find whose
		// filter CommandName read as a command, so {ping: {$exists: false}}
		// sent to payroll.salaries was named "ping" and passed terminate_auth's
		// gate unauthenticated, and OP_INSERT, OP_UPDATE, OP_DELETE and
		// OP_GET_MORE have no command at all, so the gate was skipped. mongod
		// before 5.1 runs all of them, here on the router's own connection.
		// Refused as compression is, and the connection closed with it, since
		// a legacy write expects no reply and there is no telling what follows.
		if !msg.IsCommand() {
			c.r.Stats.Unreadable.Add(1)
			c.r.Stats.Refused.Add(1)
			c.log.Warn("refused a legacy message and closed the connection",
				"opcode", msg.Header.OpCode,
				"why", "only OP_MSG and the OP_QUERY handshake carry a command this proxy can judge")
			_ = c.send(c.r.refusalFor(msg, "thermocline: refusing a legacy wire protocol message. "+
				"Only OP_MSG and the OP_QUERY handshake are accepted, because nothing else carries "+
				"a command this proxy can authorize and guard."))
			return fmt.Errorf("legacy opcode %d", msg.Header.OpCode)
		}

		if derr := msg.CheckDepth(); derr != nil {
			c.r.Stats.Refused.Add(1)
			c.log.Warn("refused a message nested too deeply", "limit", wire.MaxDepth)
			if err := c.answer(msg, c.r.tooDeep(msg)); err != nil {
				return err
			}
			continue
		}

		// Timed around the whole exchange, so what is recorded is what the
		// client waited for and not what the router thinks it did.
		started := time.Now()
		c.cmdStarted = started
		c.cls = classOf(msg)
		err = c.handle(ctx, msg)
		c.r.Metrics.Record(c.cls, time.Since(started))
		if err != nil {
			return err
		}
		// The reply has gone out. Ending the connection here is what lets the
		// client start again somewhere useful. See endAfterFailover.
		if c.closeAfterReply {
			return nil
		}
	}
}

// handle forwards one message and decides whether the reply needs work.
// answer sends a guard's reply, unless the client asked for no reply at all.
//
// A write with moreToCome set is unacknowledged: the client is not waiting and
// there is nowhere to put a refusal. That is a reason not to perform the write,
// and it was being treated as a reason not to ask whether the write was safe.
// Every guard was skipped for those messages, which is the compression finding's
// shape: a flag the client sets for reasons of its own turning off the copy-up,
// the unique key claim and the upsert judgement all at once, invisibly.
//
// Measured on a collection holding {_id: 5, name: "alice", tier: "gold",
// balance: 100} in the archive only: an unacknowledged
// updateOne({_id:5},{$set:{balance:200}},{upsert:true}) left {_id:5,
// balance:200} on both tiers, an unacknowledged insert of an _id the archive
// still held replaced the archived document, and an unacknowledged deleteMany
// left nine of twelve documents readable after an erasure. All three are shapes
// that were fixed on the acknowledged path long ago.
//
// So the guards now run for these too, and where one would have answered, the
// command is simply not performed. A dropped write is what w:0 already means to
// an application: it asked not to be told.
// tooDeep is the refusal for a message nested past wire.MaxDepth.
func (r *Router) tooDeep(msg *wire.Message) *wire.Message {
	return r.refusalFor(msg, fmt.Sprintf("thermocline: refusing a message nested deeper than %d levels", wire.MaxDepth))
}

// refusalFor is a CommandFailed error shaped as the client asked: OP_REPLY for
// a legacy query, OP_MSG otherwise.
func (r *Router) refusalFor(msg *wire.Message, errmsg string) *wire.Message {
	if msg.Header.OpCode == wire.OpQuery {
		out, err := wire.NewReply(0, msg.Header.RequestID, bson.D{
			{Key: "ok", Value: 0.0},
			{Key: "errmsg", Value: errmsg},
			{Key: "code", Value: int32(125)},
			{Key: "codeName", Value: "CommandFailed"},
		})
		if err == nil {
			return out
		}
	}
	out, _ := r.commandError(0, msg.Header.RequestID, errmsg)
	return out
}

func (c *conn) answer(msg, out *wire.Message) error {
	c.abortIfRefusedInTxn(msg, out)
	if msg.MoreToCome() {
		return nil
	}
	return c.send(out)
}

// abortIfTurnedIntoRefusal aborts the caller's transaction when the fast tier
// accepted a command and this router is sending an error in its place, such as
// a transaction refused for reaching past the fast tier. An error the fast tier
// gave is left to it: mongod has already decided what it does to the
// transaction, and aborting here could end one mongod kept.
func (c *conn) abortIfTurnedIntoRefusal(msg, reply, out *wire.Message) {
	if out == reply {
		return
	}
	rdoc, err := reply.ReplyDoc()
	if err != nil || !replyOK(rdoc) || writeFailed(rdoc) {
		return
	}
	c.abortIfRefusedInTxn(msg, out)
}

// abortIfRefusedInTxn aborts the caller's transaction when this router answered
// one of its commands with an error.
//
// mongod aborts a transaction on a write error inside it, so a commit after
// one fails. A command the router refuses never reaches mongod, and the
// transaction stayed open: a debit, then an insert of an _id only the archive
// holds answered E11000 here, caught and ignored by the application, and the
// commit then succeeded with the debit in it, where MongoDB fails it. Only
// the update path aborted, in verifyTxnKeys. An abort mongod no longer has a
// transaction for answers NoSuchTransaction, which changes nothing.
//
// Every refusal the router builds goes out through here, not only the write's:
// a distinct reaching past the fast tier inside a transaction was refused
// straight through send, the application caught it, and the commit landed the
// debit before it (testtxn, 2026-11-27).
func (c *conn) abortIfRefusedInTxn(msg, out *wire.Message) {
	name, _, nerr := msg.CommandName()
	if nerr != nil || name == "commitTransaction" || name == "abortTransaction" {
		return
	}
	cmd, err := msg.CommandDoc()
	if err != nil {
		return
	}
	t, in := txnOf(cmd)
	if !in {
		return
	}
	rdoc, rerr := out.ReplyDoc()
	if rerr != nil || (replyOK(rdoc) && !writeFailed(rdoc)) {
		return
	}
	if aerr := c.abortCallerTxn(t); aerr != nil {
		c.log.Debug("could not abort a transaction this router refused a command of", "command", name, "err", aerr)
	}
}

func (c *conn) handle(ctx context.Context, msg *wire.Message) error {
	name, db, nameErr := msg.CommandName()

	// Borrow the primary for this command. Everything below reaches the fast
	// tier through c.upstream, including the copy-up retry and the permission
	// probe, so it is populated once here rather than threaded through them.
	if err := c.borrowPrimary(ctx); err != nil {
		return err
	}
	defer func() { c.returnPrimary(c.txnOpen) }()
	c.noteTransaction(msg, name, nameErr)

	// Cleared per command. An in-transaction key check that was armed and then
	// never reached, because some path answered the command early, would
	// otherwise be consumed by whatever command came next, against ids from a
	// statement that has already finished.
	c.txnKeys = txnKeyCheck{}
	c.spec, c.mspec, c.wide = nil, nil, nil
	c.rename = nil
	c.indexDrop = nil
	c.sendInstead, c.csTail = nil, nil
	// The cursor a getMore names, so the reply that drains it can forget it.
	// See issued.go.
	c.askedCursor = 0
	if nameErr == nil && name == "getMore" {
		if cmd, cerr := msg.CommandDoc(); cerr == nil {
			if id, ok := intOf64(cmd.Lookup("getMore")); ok {
				c.askedCursor = id
			}
		}
	}

	// A handshake is answered here rather than forwarded, because a pooled
	// connection can only carry one. See answerHello.
	if c.r.cfg.TerminateAuth && nameErr == nil && isHello(name) && !msg.MoreToCome() {
		if out, done := c.answerHello(ctx, msg); done {
			return c.send(out)
		}
	}

	// A command whose name cannot be read cannot be authorized, and the
	// upstream it would go out on is logged in as the router. It used to skip
	// the gate below, whose condition is a name it could read.
	if c.r.cfg.TerminateAuth && nameErr != nil {
		c.r.Stats.Refused.Add(1)
		c.cls = ClassRefused
		if msg.MoreToCome() {
			return nil
		}
		out, uerr := c.unauthorized(msg, "the command could not be read, so it could not be authorized")
		if uerr != nil {
			return uerr
		}
		return c.send(out)
	}

	// Authentication and authorization come first, before any guard, because
	// every guard below this reads or writes data and none of them asks who is
	// calling. See gate.go.
	if c.r.cfg.TerminateAuth && nameErr == nil {
		if isSASL(name) && !msg.MoreToCome() {
			out, serr := c.handleSASL(ctx, msg, name, db)
			if serr != nil {
				return serr
			}
			return c.send(out)
		}
		if out, denied := c.gate(msg, name, db); denied {
			// An unacknowledged write carries moreToCome: the client is not
			// waiting for an answer, so there is nowhere to put the refusal.
			// That is a reason not to perform the write, and not a reason to
			// skip asking whether it was allowed. Letting it past because the
			// refusal has nowhere to go would be the quietest bypass in the
			// system: no error anywhere, and the document lands.
			if msg.MoreToCome() {
				user := "unauthenticated"
				if c.grants != nil {
					user = c.grants.User
				}
				c.log.Warn("dropped an unauthorized unacknowledged command",
					"command", name, "db", db, "user", user)
				return nil
			}
			return c.send(out)
		}
	}

	// With authentication proxied, the fast tier judges a command only when it
	// reaches it, and the guards below act first with the router's own
	// credentials. The ones that do are judged here instead. See gateproxied.go.
	if !c.r.cfg.TerminateAuth && nameErr == nil {
		if cmd, cerr := msg.CommandDoc(); cerr == nil && takesIdentityFromTransport(name, cmd) {
			c.r.Stats.Refused.Add(1)
			c.cls = ClassRefused
			c.log.Warn("refused MONGODB-X509 through the proxy, which would have authenticated "+
				"the client with the router's own certificate", "command", name)
			if msg.MoreToCome() {
				return nil
			}
			return c.send(c.r.refusalFor(msg, "thermocline: MONGODB-X509 cannot authenticate a client "+
				"through this proxy: the client's certificate ends here, and the connection to the "+
				"database carries the proxy's own. Use SCRAM, or terminate_auth."))
		}
		if out, denied := c.proxiedGate(msg, name, db); denied {
			if msg.MoreToCome() {
				c.log.Warn("dropped an unauthorized unacknowledged command", "command", name, "db", db)
				return nil
			}
			return c.send(out)
		}
	}

	// The bookkeeping database is the router's own, whatever the caller's
	// roles. See touchesBookkeeping.
	if nameErr == nil && touchesBookkeeping(msg, name, db) {
		return c.refuseBookkeeping(msg, name, db)
	}

	// A cached answer is the whole answer, so it is served before any guard
	// runs: deciding completeness for it would be deciding about a read that is
	// not happening. Authorization has already run above, and the key carries
	// who is asking. See querycache.go.
	if nameErr == nil && !msg.MoreToCome() {
		if out, hit := c.liveLookup(ctx, msg, name, db); hit {
			return c.send(out)
		}
		if out, hit := c.cacheLookup(ctx, msg, name, db); hit {
			return c.send(out)
		}
		// A read by _id on a namespace whose point reads mostly miss asks the
		// archive now, beside the fast tier. See pointspec.go.
		if name == "find" {
			c.startPointSpec(ctx, msg, db)
		}
	}

	// A write drops what was learned about the collection it changed, which is
	// what makes this cache correct for the writer rather than merely fast.
	if nameErr == nil {
		if cmd, cerr := msg.CommandDoc(); cerr == nil {
			c.cacheInvalidate(msg, name, db, cmd)
			c.liveNoteWrites(msg, name, db, cmd)
		}
	}

	// A cursor on a tiered collection that this process never handed out
	// cannot be guarded, because what guarded it died with the process that
	// opened it. See issued.go.
	if nameErr == nil && name == "getMore" && !msg.MoreToCome() {
		if out, done := c.refuseForeignGetMore(ctx, msg, db); done {
			return c.answer(msg, out)
		}
	}

	// Cursors this router owns never existed on the fast tier, so their
	// follow-ups have to be served here or the driver gets "cursor not found".
	if nameErr == nil && !msg.MoreToCome() {
		if handled, err := c.serveOwnCursors(ctx, msg, name); handled {
			return err
		}
		// A change stream with events held back hands those out first. See
		// streamheld.go.
		if handled, err := c.serveHeldStream(ctx, msg, name); handled {
			return err
		}
	}

	// Cleared before any guard runs, because a $merge claims unique keys as well
	// as an insert does, and its guard runs further up this function than the
	// write guards below. Left where it was, those claims were forgotten before
	// the reply could give them back.
	c.pendingKeys = nil

	// Aggregations are judged before they run, not on the way back. A pipeline
	// can end in $out or $merge, and acting after the fact would leave a
	// truncated collection already written.
	// Unacknowledged too. A client that sets moreToCome is saying it does not
	// want an answer, not that it does not want the guards: the write path
	// learned that the expensive way, and these two dispatches kept the old
	// habit. Measured, with an archived document nothing else held: an
	// applyOps sent with writeConcern {w:0} walked past the refusal that the
	// same command gets when it is acknowledged, and the archive held the
	// clobber seven seconds later. Where a guard would have answered, the
	// command is simply not performed and nothing is sent back, which is what
	// w:0 already means. See answer.
	if nameErr == nil && name == "aggregate" {
		// Cleared here rather than beside the guard that sets it, so that an
		// aggregation which never reaches that guard cannot have its reply
		// registered against the claims of the one before it. See
		// tieredcursor.go.
		c.aggAuth = nil

		// An aggregation can carry explain: true instead of being wrapped in an
		// explain command, and then it plans rather than runs. Every guard below
		// exists to make a pipeline that runs come out right, and each of them
		// does something to make that so: the merge target guard copies archived
		// documents up, and the completeness guard runs a writing pipeline
		// itself when the input is archived.
		//
		// Doing any of that for an explain is a side effect mongod does not
		// have. Measured: aggregate with $out and explain: true wrote nothing on
		// mongod, and through the router it wrote all ten documents into the
		// target and returned no plan at all. The client asked what would happen
		// and was told nothing, having had it happen.
		//
		// So an explained aggregation is forwarded untouched and its plan is
		// annotated on the way back, which is what the explain command already
		// does.
		cmd, cerr := msg.CommandDoc()
		explainOnly := cerr == nil && inlineExplain(cmd)
		if cerr == nil && !explainOnly {
			// The target of a $merge is judged first and separately from the
			// input. A pipeline reading something untiered, or nothing at all,
			// still writes into a collection that may be tiered, and the merge
			// decides what to do by looking at what it can see there. See
			// mergetarget.go.
			if out, done := c.guardMergeTarget(ctx, msg, cmd, db); done {
				return c.answer(msg, out)
			}
		}
		if !explainOnly {
			if out, done := c.guardAggregate(ctx, msg, db); done {
				return c.answer(msg, out)
			}
		}
	}

	// Renames split a tiered collection between the tiers, and mapReduce reads
	// every document on whichever tier it runs. Neither can be made whole
	// across two clusters, so both are refused rather than answered short. A
	// TTL index is the third: it would reach the fast tier, which holds the
	// recent part, and expire exactly the documents the archive was still
	// keeping while the old ones it is written for go untouched.
	if nameErr == nil &&
		(name == "renameCollection" || name == "mapReduce" || name == "mapreduce" ||
			name == "createIndexes" || name == "collMod" || name == "applyOps" ||
			name == "convertToCapped" || name == "cloneCollectionAsCapped" ||
			name == "create" || name == "dropIndexes") {
		if out, done := c.guardDDL(ctx, msg, db, name); done {
			return c.answer(msg, out)
		}
	}

	// Who this connection is, while authentication is proxied. Read on the way
	// past, believed only once the fast tier has accepted it. See
	// observeauth.go.
	if nameErr == nil {
		// Before the MoreToCome test: a logout sent without waiting for its
		// reply still ends the identity.
		c.forgetPrivilegesOn(name)
	}
	if nameErr == nil && !c.r.cfg.TerminateAuth && !msg.MoreToCome() {
		if cmd, cerr := msg.CommandDoc(); cerr == nil {
			c.noteProxiedAuth(name, cmd)
		}
	}

	// Which unique indexes a dropIndexes would remove has to be read before the
	// fast tier removes them, because afterwards there is nothing left to ask.
	if nameErr == nil && !msg.MoreToCome() && name == "dropIndexes" {
		if cmd, cerr := msg.CommandDoc(); cerr == nil {
			if coll, ok := stringField(cmd, "dropIndexes"); ok {
				c.noteIndexDrop(ctx, cmd, db, coll)
			}
		}
	}

	// filemd5 is the same thing for one GridFS file's chunks, and a bucket of
	// file chunks is exactly the shape this system tiers. See filemd5.go.
	if nameErr == nil && !msg.MoreToCome() && name == "filemd5" {
		if out, done := c.guardFileMD5(ctx, msg, db); done {
			return c.answer(msg, out)
		}
	}

	// dbHash reads every document and returns one hash, which cannot be
	// corrected across two tiers. See dbhash.go.
	if nameErr == nil && !msg.MoreToCome() && (name == "dbHash" || name == "dbhash") {
		if out, done := c.guardDBHash(ctx, msg, db); done {
			return c.send(out)
		}
	}

	// A command that asks about a tiered collection rather than for its
	// documents is answered by the fast tier alone, and a fast tier that has
	// never held the collection says it does not exist. Give it one first. See
	// describe.go for the four that were told so while every read worked.
	if nameErr == nil && !msg.MoreToCome() {
		c.ensureDescribable(ctx, msg, name, db)
	}

	// A cursor the fast tier was allowed to answer because a claim covered it,
	// asked for its next batch after that claim has narrowed. See
	// tieredcursor.go for what the alternative was measured to be.
	if nameErr == nil && name == "getMore" && !msg.MoreToCome() {
		if out, done := c.guardTieredGetMore(ctx, msg); done {
			return c.answer(msg, out)
		}
	}

	// count and distinct read documents the same way find does, so they need
	// the same completeness check.
	if nameErr == nil && (name == "count" || name == "distinct") && !msg.MoreToCome() {
		if out, done := c.guardSimpleRead(ctx, msg, db, name); done {
			return c.answer(msg, out)
		}
	}

	// A write naming many documents only reaches the ones the fast tier holds,
	// so the rest have to come up before it runs. Before, not after: repeating
	// the write after a copy-up would apply $inc twice.
	//
	// A write naming one document is left to the reply, where interceptWrite
	// resolves it against the archive and runs it again. Unless there is no
	// reply: an unacknowledged single-document write is judged here too,
	// because nothing downstream will judge it. See guardMultiWrite.
	if nameErr == nil && (name == "update" || name == "delete") {
		if out, done := c.guardMultiWrite(ctx, msg, db, name); done {
			return c.answer(msg, out)
		}
	}

	// A single update by _id whose _id says the document is archived has it
	// copied up first, so the statement runs once. See copyupahead.go.
	c.copiedAhead = false
	if nameErr == nil && name == "update" {
		c.copyUpAhead(ctx, msg, db)
	}

	// A sorted findAndModify picks one of several matches, and the fast tier
	// can only pick from the part it holds. Also before the write: by the time
	// a reply could be inspected the update has been applied to the wrong
	// document.
	//
	// Not gated on the reply. An unacknowledged findAndModify has no reply at
	// all, so the sort, the bare filter and the _id are all this guard's to
	// settle. See guardSortedFindAndModify.
	if nameErr == nil &&
		(name == "findAndModify" || name == "findandmodify") {
		if out, done := c.guardSortedFindAndModify(ctx, msg, db); done {
			return c.answer(msg, out)
		}
	}

	// An upsert that matches nothing does not wait to be put right on the way
	// back: it creates a document in place of the archived one and the feeder
	// then mirrors that over the archive. So it too is judged before it runs.
	if nameErr == nil &&
		(name == "update" || name == "findAndModify" || name == "findandmodify") {
		if out, done := c.guardUpsert(ctx, msg, db, name); done {
			return c.answer(msg, out)
		}
	}

	// bulkWrite is guarded before the switch below, because it is not shaped
	// like the commands there: it names its collections in nsInfo and its
	// operations point at them by position, so none of the per-command guards
	// can find a collection to act on.
	if nameErr == nil && name == "bulkWrite" {
		// An update op whose pipeline replaces the document gets the same
		// appended check as an update command; see guardReplacedRoots. Taken
		// as the command before guardBulkWrite, which may rebuild it.
		//
		// Read with its payload sequences folded in: a driver sends ops and
		// nsInfo as sequences, and read from the body alone the command had
		// no nsInfo and every guard below let it through. See wire.Inlined.
		if cmd, cerr := msg.Inlined(); cerr == nil {
			c.guardReplacedRoots(msg, cmd, name)
			if c.sendInstead != nil {
				msg, c.sendInstead = c.sendInstead, nil
			}
		}
		if cmd, cerr := msg.Inlined(); cerr == nil {
			if out, done := c.guardBulkWrite(ctx, msg, cmd); done {
				return c.answer(msg, out)
			}
		}
	}

	// Before the unique key guards, because this one is about what the document
	// says rather than about what else holds its values, and a write refused
	// here should not first walk both tiers. See reserved.go.
	if nameErr == nil {
		switch name {
		case "insert", "update", "findAndModify", "findandmodify":
			if out, done := c.guardReservedField(msg, db, name); done {
				return c.answer(msg, out)
			}
			// A pipeline update guardReplacedRoots appended its check to is the
			// command from here on, so the guards below see what will be sent:
			// guardUpdateKeys rebuilds a batch it answers in parts from the
			// message it is given, and with the original the check was lost.
			if c.sendInstead != nil {
				msg, c.sendInstead = c.sendInstead, nil
			}
			if out, done := c.guardLargeID(msg, db, name); done {
				return c.answer(msg, out)
			}
		}
	}

	// A unique key has to be claimed before the write lands, or two writes
	// racing both see a free slot.
	if nameErr == nil {
		switch name {
		case "insert":
			if out, done := c.guardInsert(ctx, msg, db); done {
				return c.answer(msg, out)
			}
		case "update", "findAndModify", "findandmodify":
			// An update can move a document onto a value an archived document
			// holds, which the fast tier's unique index cannot see any more than
			// it can for an insert. It runs after guardMultiWrite so the matched
			// documents are all present to compute keys from.
			//
			// Once a transaction is open, the documents this update will touch
			// can include ones the transaction has written and not committed,
			// which are visible only from inside its own session. There the
			// guard runs around the write instead of before it, and refuses by
			// aborting. The statement that opens the transaction is not a
			// special case for correctness, because a transaction cannot have
			// written anything before its first command.
			cmd, cmdErr := msg.CommandDoc()
			t, inTxn := txnFields{}, false
			if cmdErr == nil {
				t, inTxn = txnOf(cmd)
			}
			if inTxn && t.open {
				// Only notes what the statement is about to touch. The check
				// itself happens after the reply, below, so that everything
				// else this command needs, above all the copy-up an update
				// that matched nothing depends on, still runs untouched.
				c.prepareTxnKeyCheck(ctx, msg, cmd, db, name, t)
			} else if out, done := c.guardUpdateKeys(ctx, msg, db, name); done {
				return c.answer(msg, out)
			}
		}
	}

	// Every read is served by the fast tier's primary. Say so, because this
	// router answers as a mongos and a mongos would have routed it.
	if nameErr == nil && !msg.MoreToCome() {
		c.noteReadPreference(msg, name)
	}

	// A client that asked for exhaust replies is answered once instead.
	//
	// The server sends several replies to one request when this bit is set, and
	// this proxy reads one. The others stay in the socket and answer whatever
	// command comes next. Measured: one getMore with the bit set produced five
	// replies from mongod, and through the router the answer to the following
	// ping was a batch of that cursor's documents. See ClearExhaustAllowed.
	if msg.ExhaustAllowed() {
		c.log.Debug("clearing the exhaust bit; this proxy answers one reply per request",
			"command", name)
		msg = msg.ClearExhaustAllowed()
	}

	// A handshake that agrees a compressor would make every later command
	// unreadable here, and an unreadable command is an unguarded one.
	if nameErr == nil && isHello(name) {
		msg = c.unnegotiateCompression(msg)
		// A driver embeds a saslStart in hello to save a round trip. Forwarded
		// on the router's own connection it would try to authenticate that
		// connection as the client, which is not what anybody wants. See
		// stripSpeculativeAuth.
		if c.r.cfg.TerminateAuth {
			msg = c.dropSpeculativeAuth(msg)
			msg = c.dropClientMetadata(msg)
		}
	}

	if c.sendInstead != nil {
		msg, c.sendInstead = c.sendInstead, nil
	}

	// A find whose first batch is smaller than its limit is asked for the
	// whole limit, and only for the exchange with the fast tier: everything
	// after it reads the client's own command. See widebatch.go.
	clientMsg := msg
	if w, ok := c.widenBatch(msg); ok {
		msg = w
	}

	// A read that asked for a secondary goes to one, when there is one to use
	// and nothing about the command ties it to the primary. Everything else
	// travels on this client's own primary connection exactly as before.
	up := c.upstream
	borrowed, fromPool := c.borrowUpstream(ctx, msg, name)
	if fromPool {
		up = borrowed.conn
	}

	// A failover shows itself two ways, and both end here rather than at the
	// client. The connection dies, because a primary stepping down closes them;
	// or the connection survives and the command comes back refused. See
	// failover.go for which commands may be sent again and which must not.
	var reply *wire.Message
	var err error

	if werr := wire.Write(up, msg); werr != nil {
		if fromPool {
			// Half an exchange happened on it at most, so it cannot be reused.
			borrowed.discard()
			c.unpinExhausted(borrowed)
			return fmt.Errorf("forward to fast tier: %w", werr)
		}
		c.upstreamBroke()
		out, replayed := c.replayAfterFailover(ctx, msg, name)
		if !replayed {
			return fmt.Errorf("forward to fast tier: %w", werr)
		}
		reply = out
	} else {
		// Fire-and-forget writes expect no reply. Sending one would leave the
		// connection a message out of step for everything that follows.
		//
		// Any unique key this write claimed stays claimed. Whether the write
		// landed is exactly what an unacknowledged write does not say, and of
		// the two ways to be wrong, holding a value that turned out to be free
		// costs a later collision to clear, while releasing one the write did
		// take would hand the same value to somebody else.
		if msg.MoreToCome() {
			return nil
		}

		reply, err = wire.Read(up)
		// A reply that says more is coming means the server is mid-stream and
		// this connection has messages on it that belong to the request just
		// made. The exhaust bit is cleared on the way out so this should be
		// unreachable, and if it is ever reached the connection cannot be
		// handed to anybody else: the next borrower would be answered with
		// these documents. Throw it away instead.
		if err == nil && reply.MoreToCome() {
			c.log.Error("the fast tier answered with more replies to come; discarding the connection",
				"command", name)
			if fromPool {
				borrowed.discard()
				c.unpinExhausted(borrowed)
			} else {
				c.upstreamBroke()
			}
			return fmt.Errorf("unexpected exhaust reply from the fast tier for %q", name)
		}
		if fromPool {
			if err != nil {
				borrowed.discard()
				c.unpinExhausted(borrowed)
				return fmt.Errorf("read from fast tier: %w", err)
			}
			// A member in the set is not the same as a member that can be read
			// from, and until this existed the difference reached the client as
			// an error. See moveReadToPrimary.
			if rdoc, derr := reply.ReplyDoc(); derr == nil && isFailoverReply(rdoc) {
				if out, moved := c.moveReadToPrimary(ctx, msg, name, borrowed); moved {
					// The primary can have stepped down in the same breath, and
					// then this reply says so too. It gets exactly what a read
					// that went to the primary in the first place gets.
					reply = c.afterFailoverReply(ctx, msg, name, out)
				} else {
					c.keepOrRelease(borrowed, reply)
				}
			} else {
				c.keepOrRelease(borrowed, reply)
			}
		} else if err != nil {
			c.upstreamBroke()
			out, replayed := c.replayAfterFailover(ctx, msg, name)
			if !replayed {
				return fmt.Errorf("read from fast tier: %w", err)
			}
			reply = out
		} else if !fromPool {
			reply = c.afterFailoverReply(ctx, msg, name, reply)
		}
	}
	msg = clientMsg
	if c.wide != nil {
		c.wide.reply = reply
	}

	// Every reply from the fast tier says what time the cluster thinks it is,
	// so this costs a lookup on a document already in hand. A read that later
	// falls through to the archive waits for mirroring to reach that instant.
	// See freshness.go.
	c.r.noteOpTime(reply)

	if nameErr != nil {
		return c.send(reply)
	}

	// A unique index the fast tier turned down never happened either, and the
	// keys for it were claimed before the command was forwarded. See
	// newuniqueindex.go for why that order.
	c.releaseIndexKeysIfBuildFailed(ctx, reply)

	// A write the fast tier rejected, in whole or in part, gives back the claims
	// of the documents that did not land, and only those: see releaseUnheld
	// for what releasing all of them cost.
	if len(c.pendingKeys) > 0 {
		if rdoc, derr := reply.ReplyDoc(); derr != nil || !replyOK(rdoc) || writeFailed(rdoc) {
			c.r.releaseUnheld(ctx, c.pendingKeys)
		}
		c.pendingKeys = nil
	}

	// An index change makes what this router remembers about the collection
	// wrong, and the window that matters most is right after somebody declares
	// a field unique.
	if cmd, cerr := msg.CommandDoc(); cerr == nil {
		if coll, ok := indexDDL(cmd, name); ok {
			// Whether the fast tier did it. Forgetting what this router
			// remembers is safe either way and stays unconditional; acting on
			// the archive or building on the fast tier is not. A drop the fast
			// tier refused, for a client that may not drop or has not even
			// authenticated, still dropped the archive's view with the
			// router's own account, and a refused create still mirrored the
			// collection and built its indexes.
			applied := false
			if rdoc, derr := reply.ReplyDoc(); derr == nil {
				applied = replyOK(rdoc)
			}
			// Said here rather than left to `cline indexes`, which is a report
			// somebody has to remember to run, and this is the moment the
			// divergence is made. See newindex.go.
			if name == "createIndexes" {
				c.noteIndexNotOnTheArchive(ctx, cmd, db, coll, reply)
			}
			// Stale rather than forgotten, and then read again on purpose.
			// Forgetting leaves nothing for the next listing to be compared
			// against, and that comparison is what notices a unique index has
			// gone: it is what says so in the log and what releases the claims
			// the index made. Reading it here rather than leaving it to the
			// next write, because a dropIndexes is often the last thing an
			// operator does to a collection for a while.
			c.r.staleIndexes(db + "." + coll)
			// Before BumpIndexGen below, which is not a detail: bumping the
			// generation makes the next completeness read drop the cached
			// listing, and this comparison needs it.
			c.r.refreshIndexes(ctx, db+"."+coll)
			c.r.forgetHint(db + "." + coll)
			c.r.forgetView(db + "." + coll)
			// And tell the other routers. They read the claim on the hot path
			// anyway, so the number rides there. Best effort, because the DDL
			// has already been applied and failing the client's command over a
			// bookkeeping write would be worse than the disagreement this
			// exists to shorten.
			//
			// This said "no change stream carries index DDL", which stopped
			// being true when the fast tier watch started asking for
			// showExpandedEvents: on 6.0 and up another router hears the
			// createIndexes itself. See watchFastTier and
			// noteFastTierIndexDDL. Two mechanisms rather than one on purpose,
			// and a comment asserting the opposite of what another file does is
			// how a reader ends up trusting the wrong one:
			//
			//   - showExpandedEvents is 6.0 and up, and this supports 4.2,
			//     where passing it makes the whole stream fail to open. Below
			//     6.0 this is the only way another router hears anything.
			//   - a router whose watch is down, for a privilege it lacks or a
			//     tier it cannot reach, still reads claims.
			//
			// So the generation is the floor and the stream is the fast path.
			if applied && c.r.cfg.Manages(db+"."+coll) {
				if berr := c.r.marks.BumpIndexGen(ctx, db+"."+coll); berr != nil {
					c.log.Warn("could not tell the other routers the unique indexes changed",
						"ns", db+"."+coll, "err", berr,
						"effect", "another router keeps its old listing for up to a minute, and "+
							"does not claim keys for an index it has not seen",
						"action", "run cline keys --rebuild, or restart the routers to have it "+
							"enforced everywhere at once")
				}
			}
			// The definitions a rebuilt fast tier gets back. Only for what the
			// fast tier applied, because a refused dropIndexes removing a row
			// would lose an index on the next rebuild. See indexdefs.go.
			if applied && c.r.cfg.Manages(db+"."+coll) {
				c.r.noteIndexDefs(ctx, db+"."+coll, name)
			}
			// drop and create are the two that change which collection lives
			// under a name, and either half can arrive here without the other:
			// a collection dropped out of band and created through this router
			// leaves it remembering the one before.
			if name == "drop" || name == "create" {
				// The fast tier holds none of it either way: a drop removed it
				// and a create makes it empty. A cached claim that it holds all
				// of it is wrong from this instant, and this is the cache whose
				// staleness decides whether a read skips the archive, so it is
				// the one that should be cleared soonest rather than last.
				//
				// create was missing while its two neighbours below had it, on
				// the reasoning written above them. The window is the claim
				// cache TTL, five seconds, because the feeder sees the drop on
				// the fast tier's change stream and withdraws the recorded
				// claim whichever way the drop arrived. Five seconds of reads
				// answered from an empty collection is still worth not having.
				//
				// No reproduction to point at, and that is stated rather than
				// dressed up: the check written for it passes either way,
				// because a create does enough work of its own, mirroring the
				// collection and starting an index build, that the cache has
				// expired before the next read. It is here because holding a
				// claim that the fast tier holds everything, moments after
				// making it empty, is wrong on its face.
				//
				// One list, shared with the drop this router hears about on
				// the fast tier's change stream rather than performs. They
				// were written separately and had already drifted: this one
				// left the remembered hint and the remembered view standing,
				// so a collection dropped and recreated here went on having a
				// dropped partial index's filter reproduced against the
				// archive for up to a minute, which asks a narrower question
				// than the client asked and answers short.
				//
				// The indexer's half of that list is the one worth naming
				// here: it records a namespace as done once the fast tier has
				// the collection and its indexes, and never asks again. A drop
				// makes that untrue, and without clearing it the collection
				// comes back with nothing but _id_, every query on it scans,
				// and a unique index the archive still carries is not enforced
				// on the fast tier at all.
				c.r.forgetDropped(db + "." + coll)
				// And the archive's copy, when what it holds under that name is
				// a view. A view has no documents, so the rule that a drop is
				// never replayed does not reach it. See dropArchiveView.
				if applied {
					c.r.dropArchiveView(ctx, db+"."+coll)
				}
			}
			if name == "create" && applied {
				ns := db + "." + coll
				// The archive's copy is created by the feeder's first mirrored
				// insert, which carries no options at all, so a collection
				// created here with a collation is a different collection down
				// there. Synchronously, and before the index build below,
				// because the write that follows a create can be immediate and
				// the feeder is mirroring it within the second.
				//
				// A view arrives as a create too, carrying viewOn and a
				// pipeline, and it is mirrored whether or not anything tiers
				// it. A view holds no documents, so nothing ever mirrors one:
				// the archive would not have it, and repointing the
				// application at the archive is what rollback is. The runbook
				// already says an adoption's views have to exist on both
				// sides, and this keeps that true for the ones created
				// afterwards.
				_, viewErr := cmd.LookupErr("viewOn")
				isView := viewErr == nil
				if isView || c.r.cfg.Manages(ns) {
					promote.MirrorCollection(ctx, c.r.hot, c.r.cold, db, coll, c.log)
				}

				// Forgetting only clears the record that it was done; the
				// build happens on the next Ensure, and without this that
				// waited for a client to list the catalog. The collection
				// exists on the fast tier from this moment and has nothing but
				// _id_, so this is exactly when there is something to do.
				//
				// In the background and rate limited inside the indexer, the
				// same as the catalog path.
				c.r.goSafely("building the archive's indexes on the fast tier", func() {
					c.r.indexer.Ensure(context.WithoutCancel(ctx), ns)
				})
			}
			// A collection's collation is fixed at creation, so the only way it
			// changes is a drop and a recreate, which comes through here.
			c.r.forgetCollation(db + "." + coll)
		}
		// dropDatabase names no collection, so nothing above sees it, and every
		// collection it removed is one this router still remembers something
		// about. The query cache already had its own case for this; the rest
		// did not. See forgetEverythingIn.
		if name == "dropDatabase" {
			c.r.forgetEverythingIn(db)
		}
	}

	// And the fast tier's answer to it, before replyHello answers a handshake
	// and returns.
	if !c.r.cfg.TerminateAuth && c.authPending {
		if rdoc, derr := reply.ReplyDoc(); derr == nil {
			c.confirmProxiedAuth(name, rdoc)
		}
	}

	if isHello(name) {
		return c.replyHello(msg, reply)
	}

	// A change stream on a tiered collection reports the evictor's removals as
	// deletes and copy-ups as inserts. Both are this system's own work, and
	// neither happened as far as the application is concerned.
	if name == "aggregate" {
		if cmd, cerr := msg.CommandDoc(); cerr == nil {
			// The reply is rewritten when this batch carried tiering events,
			// which is what a consumer resuming from a stored token reads.
			//
			// Carried on rather than sent from here, so that everything an
			// aggregate reply is still put through -- registering the claims a
			// getMore will be judged against, above all -- sees exactly what the
			// client will. Returning early skipped all of it.
			if out, filtered := c.noteChangeStream(ctx, cmd, db, reply); filtered {
				reply = out
			}
		}
	}
	if name == "getMore" {
		// A cursor the member now in use never made may be on the one that
		// stopped being primary. See parked.go.
		if out, ok := c.retryLostCursor(msg, reply); ok {
			reply = out
		}
		// A cursor that has just been drained has no more getMores to guard, so
		// the claim it was authorised by is forgotten here rather than left for
		// the idle reaper. Without this every tiered cursor a BI tool opens sits
		// in that map for the ten minutes mongod would keep the cursor itself.
		c.forgetExhaustedTieredCursor(msg, reply)
		if out, filtered := c.filterChangeStream(ctx, msg, reply); filtered {
			return c.send(out)
		}
		// A later batch of a listCollections cursor still carries this
		// router's own scratch collections, because only the first batch is
		// filtered where the archive's half is added. See listcollections.go.
		if out, filtered := c.filterListCollectionsGetMore(msg, reply); filtered {
			return c.send(out)
		}
		// A cursor neither this router nor the fast tier knows. See
		// cursorlost.go for the two things it can be and why the id cannot say
		// which.
		if out, said := c.explainCursorNotFound(msg, reply); said {
			return c.send(out)
		}
	}
	if name == "killCursors" {
		if cmd, cerr := msg.CommandDoc(); cerr == nil {
			for _, id := range cursorIDsOf(cmd) {
				c.r.changeStreams.drop(id)
			}
		}
	}

	// An explain describes the fast tier, which may not be where the query it
	// explains would run. Say so beside the plan rather than instead of it.
	// A rename the fast tier accepted has an archive to move behind it.
	if c.rename != nil && name == "renameCollection" {
		rdoc, derr := reply.ReplyDoc()
		c.finishRename(ctx, derr == nil && replyOK(rdoc))
	}
	// And a unique index the fast tier dropped has one to drop behind it, or
	// the archive goes on refusing values the router now accepts.
	if c.indexDrop != nil && name == "dropIndexes" {
		rdoc, derr := reply.ReplyDoc()
		if cmd, cerr := msg.CommandDoc(); cerr == nil {
			c.finishIndexDrop(ctx, derr == nil && replyOK(rdoc), cmd)
		}
	}

	if name == "explain" || (name == "aggregate" && inlineExplainOf(msg)) {
		if out, done := c.annotateExplain(ctx, msg, db, reply); done {
			return c.send(out)
		}
	}

	rewritten, err := c.intercept(ctx, msg, name, db, reply)
	if errors.Is(err, errArchiveBehind) {
		// Not the fast tier's answer, which is the whole point of refusing:
		// a find would get the part the fast tier holds as if it were all of
		// it, and a write whose copy-up was refused would report matching
		// nothing. See config.FreshnessStrict.
		if out, rerr := c.staleRefusal(msg, err); rerr == nil {
			return c.answer(msg, out)
		}
	}
	if err != nil && namesADocument(name) {
		// The fast tier matched nothing and the archive could not be asked
		// whether that was the truth, so its answer is the one thing not to
		// send. On the box on 2026-11-26, with the archive's primary gone under
		// the blog, deleteOne of an archived article was told deletedCount 0,
		// and the article stayed live in the archive. interceptWrite returns
		// the error for exactly this reason; it was sent the fast tier's answer
		// here regardless.
		c.r.Stats.Refused.Add(1)
		c.cls = ClassRefused
		//
		// Either tier can be the one that failed: the archive read, or the
		// copy-up onto a fast tier with no primary, so the message names
		// neither as the cause and the error that follows says which.
		c.log.Warn("refused a command whose miss could not be settled against the archive",
			"command", name, "err", err)
		if out, rerr := c.r.commandError(msg.Header.RequestID, msg.Header.RequestID,
			"thermocline: refusing this "+name+" because the fast tier matched nothing and the "+
				"archive's copy could not be looked up or brought back, so nothing can say whether "+
				"the document exists; retry once both tiers answer: "+err.Error()); rerr == nil {
			return c.answer(msg, out)
		}
	}
	if err != nil {
		c.log.Warn("routing failed, returning the fast tier's answer",
			"command", name, "err", err)
		return c.send(reply)
	}
	// Again, on what the interception produced, because it may have done the
	// write the client asked for.
	//
	// A deleteOne naming a document the fast tier does not hold matches nothing
	// there, and that first reply is the one noted above. The interception then
	// copies the document up and runs the delete again, and *that* is when the
	// document goes. Noting only the first reply leaves the barrier waiting for
	// an instant before the delete, so a read that falls through a moment later
	// is told mirroring has caught up when the tombstone is still in flight,
	// and the archive answers with the document the client has just deleted.
	//
	// Measured with the feeder given a backlog to fall behind on: one round in
	// thirty deleted a document, was told deletedCount 1, and counted it again
	// immediately afterwards. stale_reads stayed at zero throughout, because
	// the barrier believed it had caught up. Taking the maximum, so a second
	// call can only move it forward.
	c.r.noteOpTime(rewritten)

	// Inside a transaction the unique key guard runs here, on what the write
	// actually produced, rather than on a guess made before it ran. Nothing is
	// visible outside the transaction yet, so a duplicate can still be refused
	// by aborting it.
	if out, done := c.verifyTxnKeys(ctx, msg, rewritten, name); done {
		return c.send(out)
	}
	// What the client is actually given is what is learned from, whichever tier
	// it came from and whatever was rewritten on the way.
	c.cacheStore(rewritten)
	c.abortIfTurnedIntoRefusal(msg, reply, rewritten)
	return c.send(rewritten)
}

// replyHello rewrites the handshake so the driver stays with this proxy.
func (c *conn) replyHello(msg, reply *wire.Message) error {
	c.r.holdHelloAfterFailover()
	doc, err := reply.ReplyDoc()
	if err != nil {
		return c.send(reply)
	}
	out, err := mongosIdentity(doc)
	if err != nil {
		return c.send(reply)
	}
	// A driver that embedded a saslStart in hello gets no speculative result
	// back, so it falls back to an explicit conversation, which is the one this
	// router terminates. The legacy OP_QUERY handshake cannot be rewritten on
	// the way out to the fast tier, so this is where that case is caught: the
	// saslStart reached the fast tier, nothing ever continues it there, and the
	// upstream connection keeps the identity the router gave it.
	if c.r.cfg.TerminateAuth {
		out = dropSpeculativeResult(out)
	}

	var rewritten *wire.Message
	if msg.Header.OpCode == wire.OpQuery {
		rewritten, err = wire.NewReply(reply.Header.RequestID, msg.Header.RequestID, out)
	} else {
		rewritten, err = wire.NewMsg(reply.Header.RequestID, msg.Header.RequestID, out)
	}
	if err != nil {
		return c.send(reply)
	}
	return c.send(rewritten)
}

// currentPrimary returns the fast tier address raw connections use.
func (r *Router) currentPrimary() string {
	r.primaryMu.RLock()
	defer r.primaryMu.RUnlock()
	return r.primary
}

// errNoPrimaryYet says the lookup reached the fast tier and there is no primary
// to point at, which is an election rather than a failure.
var errNoPrimaryYet = errors.New("the fast tier has no primary yet")

// refreshPrimary asks the fast tier which member is currently primary.
//
// Raw byte proxying needs one address, but a replica set moves. Re-resolving
// through the driver, which already tracks topology, keeps a failover from
// being permanent.
func (r *Router) refreshPrimary(ctx context.Context) error {
	var hello struct {
		Primary  string   `bson:"primary"`
		Me       string   `bson:"me"`
		Hosts    []string `bson:"hosts"`
		SetName  string   `bson:"setName"`
		Writable bool     `bson:"isWritablePrimary"`
	}
	err := r.hot.Database("admin").
		RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)
	if err != nil {
		return fmt.Errorf("resolve fast tier primary: %w", err)
	}

	addr := hello.Primary
	if addr == "" {
		// `me` is the right answer only where there is no set to have a
		// primary. A replica set member that knows of no primary is an election
		// in progress, and pinning whichever member answered would pin a
		// secondary: every write through it would be refused, and the refusal
		// would look exactly like the stale pin this function exists to clear.
		// Reachable whenever the fast tier URI carries a read preference, which
		// is the operator's to write.
		if hello.SetName != "" || len(hello.Hosts) > 0 {
			return errNoPrimaryYet
		}
		addr = hello.Me
	}
	if addr == "" {
		return errors.New("fast tier reported no primary address")
	}

	r.primaryMu.Lock()
	// The member that just refused a write, named again within the window a
	// step-down lasts, is a member whose view has not caught up rather than an
	// answer. In the first moments after a step-down the member the driver asks
	// can still name the old primary, and pinning it sent the reconnecting
	// client straight back to the member that refused: its one retry was
	// refused too. Measured in full host sweeps on 2026-09-25 and 26, a write
	// across a step-down failed after 2.4 seconds and a write while the set had
	// no primary failed after 7.4, both with "not primary", where a driver
	// talking to the set would have waited in server selection. It is answered
	// as an election still running, so every caller keeps asking.
	if !r.acceptsPrimary(addr, hello.Me, hello.Writable, time.Now()) {
		r.primaryMu.Unlock()
		return errNoPrimaryYet
	}
	r.refusedBy = nil
	changed := r.primary != addr
	old := r.primary
	r.primary = addr
	r.members = hello.Hosts
	r.primaryRefused = false
	r.primaryMu.Unlock()

	if changed {
		// Idle connections to the member that is no longer primary are useless
		// and worse than useless: handing one out means a write refused with
		// "not primary" for a reason the client cannot act on. The pool for the
		// new address fills itself on demand.
		if old != "" {
			r.closePool(old)
		}
		r.log.Info("fast tier primary resolved", "addr", addr)
	}
	return nil
}

// primaryProbeEvery is the shortest interval between two re-resolutions
// prompted by a refusal.
const primaryProbeEvery = time.Second

// primaryProbeWait bounds one such lookup. It is generous enough to cross an
// ordinary election and short enough that a fast tier with no primary at all
// does not accumulate probes. It also bounds how long a refused client's reply
// is held before its connection is closed, and ten seconds was measured to be
// too long: a write while the set had no primary then failed with "Server
// ended moreToCome unexpectedly" in three runs of four.
const primaryProbeWait = 5 * time.Second

// primaryMoved re-resolves the pinned fast tier address after a member has said
// it is no longer the primary.
//
// dialPrimary already re-resolves when a dial fails, which covers a member that
// died. A stepDown is the other half and it looks nothing like that: the member
// stays up, keeps accepting connections and answers every command with
// NotPrimaryNoSecondaryOk, so nothing ever fails to dial and nothing ever asks
// again. Measured before this existed, with `terminate_auth` off so no command
// could be replayed: one stepDown on the fast tier, and seven minutes later
// every command through the router still failed, including from clients that
// connected after the election was over. The pinned address never moved, and
// the router said nothing about it.
//
// The command that prompted this still fails, which is honest: whether it was
// applied is exactly what a lost acknowledgement does not say, and replaying it
// is decided in failover.go on much narrower grounds. What this buys is that
// the next command reaches the new primary rather than the same secondary.
//
// It runs in the background because the caller is holding a client's reply. The
// driver tracks the topology continuously but its own view may still be mid
// election, and waiting for that here would stall a connection that has an
// answer to deliver.
//
// by is the member whose reply said "not primary", which is not always the one
// this router is pinned to. A connection keeps the member it was opened to, so
// a refusal can arrive from the old primary after the pin has already moved to
// the new one. Recording the pin as the refuser then turned away the real
// primary for primaryWait: measured in a host sweep on 2026-09-29, the new
// primary was writable from 17:11:20.542 and every lookup until 17:11:25.56
// answered "no primary yet", and the client's retry was closed unanswered.
func (r *Router) primaryMoved(by string) {
	// Before the throttle, because every refusal is evidence about the pin
	// whether or not this one is the caller that gets to go and look.
	r.primaryMu.Lock()
	if by == "" {
		by = r.primary
	}
	if by == r.primary {
		// A refusal from a member the router has already moved off says
		// nothing about the pin, so only this one marks it doubtful.
		r.primaryRefused = true
	}
	if by != "" {
		if r.refusedBy == nil {
			r.refusedBy = map[string]time.Time{}
		}
		r.refusedBy[by] = time.Now()
	}
	r.primaryMu.Unlock()

	r.primaryProbeMu.Lock()
	if r.primaryProbing != nil || time.Since(r.primaryProbeAt) < primaryProbeEvery {
		r.primaryProbeMu.Unlock()
		return
	}
	done := make(chan struct{})
	r.primaryProbing = done
	r.primaryProbeAt = time.Now()
	r.primaryProbeMu.Unlock()

	go func() {
		// Releasing the waiters is outside the recovery and in a defer, so it
		// happens whether the probe finished or panicked. Inside, a panic would
		// leave primaryProbing set and every caller of awaitPrimaryProbe
		// waiting on a channel nothing will ever close: the process used to die
		// instead, which at least did not hang.
		defer func() {
			r.primaryProbeMu.Lock()
			r.primaryProbing = nil
			r.primaryProbeMu.Unlock()
			close(done)
		}()
		r.safely("finding the fast tier's primary", func() {
			ctx, cancel := context.WithTimeout(context.Background(), primaryProbeWait)
			defer cancel()
			if err := r.movedOff(ctx); err != nil {
				r.log.Warn("the pinned fast tier member stopped being primary, and which member took over could not be resolved",
					"pinned", r.currentPrimary(), "err", err)
			}
		})
	}()
}

// awaitPrimaryProbe waits for a re-resolution already under way, if there is
// one.
//
// Without this the fix above is a race the client can win. A driver retries as
// soon as it sees the refusal, and the connection it opens dials whatever
// address this router is pinned to, so a retry that arrives before the lookup
// finishes lands on the same member that just refused it. Measured: the retry
// succeeded three times out of four and failed the fourth, which is the worst
// kind of working.
//
// The wait costs the refused command about a second, on a command that has
// already failed, and it is bounded twice over: by the probe's own timeout and
// by the caller's context. A driver talking straight to the replica set would
// be blocking in server selection for longer.
// movedOff re-resolves the primary until a lookup succeeds, or the context
// ends. A lookup naming the member that just refused does not succeed; see
// refreshPrimary.
//
// One lookup was not enough. It asks whichever member the driver picks who the
// primary is, and in the first moments after a step-down a member that has not
// yet heard still names the old one, so the router pinned the member that had
// just refused. The client's connection was then closed, its driver reconnected
// to that same member, and its one retry was refused too. Measured in two full
// host sweeps on 2026-09-25 and 26: a proxied write across a step-down failed
// after 2.4 seconds, and a write while the set had no primary failed after 7.4,
// both with "not primary"; nineteen runs of the suite alone never showed it,
// because an idle box finishes the election before the first lookup.
//
// namesTheRefuser says a lookup's answer is the member that refused a write
// within the last primaryWait, which is a view that has not caught up. The
// caller holds primaryMu.
func (r *Router) namesTheRefuser(addr string, now time.Time) bool {
	at, ok := r.refusedBy[addr]
	return ok && now.Sub(at) < primaryWait
}

// acceptsPrimary decides whether a lookup's answer may be pinned. The caller
// holds primaryMu.
//
// The member that refused is turned away only while somebody else names it. A
// member answering for itself that it is the writable primary is not a view
// that has not caught up, it is the primary, and a refuser can be re-elected:
// on a three-member set with the other two frozen it is the likeliest winner.
// Measured in testfailover on 2026-09-29, the member that refused at 18:38:46
// was elected again at 18:38:52 and stayed primary until 18:39:28, and the
// router answered "no primary yet" throughout and gave the client up at
// 18:39:08.
func (r *Router) acceptsPrimary(addr, me string, writable bool, now time.Time) bool {
	if writable && me == addr {
		return true
	}
	return !r.namesTheRefuser(addr, now)
}

func (r *Router) movedOff(ctx context.Context) error {
	for {
		err := r.refreshPrimary(ctx)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (r *Router) awaitPrimaryProbe(ctx context.Context) {
	r.primaryProbeMu.Lock()
	done := r.primaryProbing
	r.primaryProbeMu.Unlock()
	if done == nil {
		return
	}
	timer := time.NewTimer(primaryProbeWait)
	defer timer.Stop()
	select {
	case <-done:
	case <-ctx.Done():
	case <-timer.C:
	}
}

// primaryWait is how long a new connection waits for the fast tier to have a
// primary, mirroring a driver's serverSelectionTimeoutMS.
//
// This matters because of an asymmetry the proxy creates. Talking to a replica
// set directly, a driver that loses the primary blocks in server selection
// until a new one is elected, and the application sees a pause. Talking to the
// router, the client only knows about one server and that server stays up, so
// there is no server selection to do: a failed dial upstream came straight back
// as an error and the write failed outright. Measured during an election, six
// writes a second apart failed rather than pausing. Waiting here restores the
// behaviour the application would have had without the proxy.
const primaryWait = 20 * time.Second

// primaryKnown reports whether the pinned address is still believed to be the
// primary, meaning no member has refused a command as not primary since the
// last successful lookup.
func (r *Router) primaryKnown() bool {
	r.primaryMu.RLock()
	defer r.primaryMu.RUnlock()
	return !r.primaryRefused
}

func (r *Router) dialPrimary(ctx context.Context) (net.Conn, string, error) {
	d := net.Dialer{Timeout: 5 * time.Second}
	deadline := time.Now().Add(primaryWait)

	var lastErr error
	for attempt := 0; ; attempt++ {
		// A failed dial is not what finds a stale pin, and waiting for one is
		// why this used to fail. A member that steps down stays up and keeps
		// accepting connections, so the dial below succeeds against a member
		// that will refuse every command: the wait never engaged and the client
		// was told "not primary" on its first write instead of pausing.
		// Measured with the two other members frozen so no election could
		// finish: the write failed outright, where a driver talking to the set
		// directly would have blocked in server selection. So when the last
		// thing this router heard was a refusal, ask who is primary before
		// dialing anybody, and keep asking until somebody is.
		for !r.primaryKnown() {
			rctx, cancel := context.WithTimeout(ctx, primaryProbeWait)
			err := r.refreshPrimary(rctx)
			cancel()
			if err == nil {
				break
			}
			lastErr = err
			if time.Now().After(deadline) || ctx.Err() != nil {
				return nil, "", fmt.Errorf("the fast tier has no primary to connect to: %w", lastErr)
			}
			select {
			case <-ctx.Done():
				return nil, "", ctx.Err()
			case <-time.After(500 * time.Millisecond):
			}
		}
		addr := r.currentPrimary()
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err == nil {
			secured, terr := r.upstreamTLS(conn, addr)
			if terr != nil {
				return nil, "", terr
			}
			secured = bufferedUpstream(secured)
			if attempt > 0 {
				r.log.Info("fast tier reachable again", "addr", addr, "waited", time.Since(deadline.Add(-primaryWait)).Round(time.Second))
			}
			return secured, addr, nil
		}
		lastErr = err

		// The address is stale after a failover, and during the election there
		// may be no primary at all to re-resolve to.
		_ = r.refreshPrimary(ctx)

		if time.Now().After(deadline) || ctx.Err() != nil {
			return nil, "", fmt.Errorf("dial %s: %w", addr, lastErr)
		}
		select {
		case <-ctx.Done():
			return nil, "", ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// afterFailoverReply gives a reply from the primary the treatment a reply saying
// the primary moved needs, and returns the reply to send.
//
// Anything that is not such a reply comes back untouched, so callers can hand
// every primary reply through this rather than deciding first.
func (c *conn) afterFailoverReply(ctx context.Context, msg *wire.Message, name string, reply *wire.Message) *wire.Message {
	rdoc, derr := reply.ReplyDoc()
	if derr != nil || !isFailoverReply(rdoc) {
		return reply
	}
	// Whether or not this command can be sent again, the address this router is
	// pinned to is wrong from here on.
	c.r.primaryMoved(c.upstreamMember())
	if out, replayed := c.replayAfterFailover(ctx, msg, name); replayed {
		return out
	}
	c.endAfterFailover(ctx)
	return reply
}

// upstreamMember names the member this connection's primary upstream goes to:
// the pool's for a borrowed one, the one it was dialed to otherwise. Empty when
// it holds none.
func (c *conn) upstreamMember() string {
	if c.lease != nil {
		return c.lease.pool.addr
	}
	return c.dialed
}

func isClosed(err error) bool {
	return errors.Is(err, io.EOF) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, io.ErrUnexpectedEOF)
}

// forgetEverythingIn drops what this router remembers about every namespace it
// manages in one database.
//
// For dropDatabase, which removes them all at once and names none of them. The
// per collection path is driven by indexDDL, and a command naming no collection
// never reaches it, so a database dropped through the router left every cached
// claim and collation in it standing.
//
// The claim recorded in the archive is a separate matter and outlives this: the
// warmer notices a fast tier that has lost its contents and withdraws it. This
// closes the router's own window, which is the one that opens immediately.
func (r *Router) forgetEverythingIn(db string) {
	// What this router remembers, rather than what the configuration lists.
	// They are the same set for a deployment that names its namespaces, and a
	// namespace it names but has never touched has nothing cached to forget
	// anyway. They are not the same set when `feeder.namespaces` is empty,
	// which tiers everything: reading the list there found nothing to forget
	// and left every cached answer for a database that had just gone.
	for _, ns := range r.rememberedIn(db) {
		// Deliberately the same list as forgetDropped, which is what a drop of
		// one collection runs, and deliberately without forgetIndexes for the
		// reason written there: the unique index listing is the one memory whose
		// staleness is a refusal rather than a wrong answer, and re-reading it
		// now would replace a listing that is merely old with an empty one, off
		// a database that has just gone. Empty is the direction that lets a
		// duplicate of an archived document through, and the archive still holds
		// every document the constraint covered, because a drop is never
		// replayed there.
		//
		// This list had it and forgetDropped did not, which is the drift a
		// single list exists to stop. No reproduction: the listing expires on
		// indexRefresh anyway, so the window is a minute rather than for ever.
		// It is here because two lists disagreeing about which way a cache is
		// allowed to be stale is how the next reader gets it wrong.
		r.forgetDropped(ns)
	}
}

// rememberedIn names every namespace in one database this router holds a cached
// answer about.
//
// The union of the caches forgetDropped clears, which is what makes it the right
// list: a namespace none of them holds has nothing that could be stale.
func (r *Router) rememberedIn(db string) []string {
	prefix := db + "."
	seen := map[string]bool{}
	take := func(ns string) {
		if strings.HasPrefix(ns, prefix) {
			seen[ns] = true
		}
	}

	r.wmCache.mu.Lock()
	for ns := range r.wmCache.entries {
		take(ns)
	}
	r.wmCache.mu.Unlock()

	r.brackets.mu.Lock()
	for ns := range r.brackets.byNS {
		take(ns)
	}
	r.brackets.mu.Unlock()

	r.collCache.mu.Lock()
	for ns := range r.collCache.fetched {
		take(ns)
	}
	r.collCache.mu.Unlock()

	r.hintCache.mu.Lock()
	for ns := range r.hintCache.byNS {
		take(ns)
	}
	r.hintCache.mu.Unlock()

	r.viewCache.mu.Lock()
	for ns := range r.viewCache.fetched {
		take(ns)
	}
	r.viewCache.mu.Unlock()

	out := make([]string, 0, len(seen))
	for ns := range seen {
		out = append(out, ns)
	}
	return out
}

// authMode names which of the two authentication modes is running.
func authMode(terminated bool) string {
	if terminated {
		return "terminated"
	}
	return "proxied"
}

// warnTerminatedAuth says, every start, what terminating authentication means.
//
// It is off by default and it is the one setting here that moves a decision out
// of mongod. Proxied, every command is judged by the fast tier against the
// account the client authenticated as, and this proxy cannot grant what mongod
// would refuse. Terminated, the router authenticates the client itself and
// checks every command against the privileges it loaded, so its own
// authorisation gate is the only thing between a client and somebody else's
// data.
//
// That gate denies by default and has fifty six checks behind it, including the
// ones that caught it allowing a $lookup, a $merge and an unacknowledged write
// it should have refused. A clean pilot says the mode serves an application
// correctly; it does not say the gate cannot be got round, and those are
// different claims.
//
// Said on every start rather than once in a document, because the setting is one
// line in a config file and the person who turns it on is not always the person
// who reads the log afterwards.
func (r *Router) warnTerminatedAuth() {
	if !r.cfg.TerminateAuth {
		return
	}
	r.log.Warn("this router is authenticating clients itself, rather than letting the fast tier do it",
		"setting", "router.terminate_auth",
		"meaning", "every command is checked against privileges this router loaded, so its own "+
			"authorisation gate is the only thing between a client and somebody else's data; "+
			"with the setting off the fast tier judges every command and this proxy cannot "+
			"grant what mongod would refuse",
		"why_it_is_on", "it buys read preference, connection pooling and a client's own retry "+
			"finishing a write across a failover, none of which are possible while one upstream "+
			"connection carries one client's SCRAM exchange",
		"before_relying_on_it", "have somebody who did not write the gate review it; the default "+
			"is off and staying off costs only those three things")
}

// remoteAddr names a client for a log line, without assuming there is one: a
// connection can be closed by the time a panic is being reported.
func remoteAddr(c net.Conn) string {
	if c == nil {
		return "unknown"
	}
	a := c.RemoteAddr()
	if a == nil {
		return "unknown"
	}
	return a.String()
}

// startMessageDeadline gives the client router.message_timeout to finish the
// message whose header has just arrived. See config.RouterConfig.MessageTimeout.
//
// Not when the whole message is already in the read buffer, which is how most
// commands arrive: reading the rest of it cannot wait on the client, and
// setting and clearing a deadline on every command was 1% of the router's CPU
// on plgm's mix in a profile of 2026-12-16.
func (c *conn) startMessageDeadline(length int32) {
	c.deadlineSet = false
	d := c.r.cfg.MessageTimeout.D()
	if d <= 0 {
		return
	}
	if c.clientIn != nil && int64(c.clientIn.Buffered()) >= int64(length)-wire.HeaderLen {
		return
	}
	_ = c.client.SetReadDeadline(time.Now().Add(d))
	c.deadlineSet = true
}

// endMessageDeadline takes the deadline off once the message is whole, so a
// connection quiet between messages is never closed for it.
func (c *conn) endMessageDeadline() {
	if c.deadlineSet {
		_ = c.client.SetReadDeadline(time.Time{})
		c.deadlineSet = false
	}
}

// overCap closes and counts a client accepted with router.max_connections
// already open, warning at most once a minute, and reports whether it did.
func (r *Router) overCap(client net.Conn, open int64, warned *time.Time) bool {
	max := r.cfg.MaxConnections
	if max <= 0 || open < int64(max) {
		return false
	}
	_ = client.Close()
	r.Stats.ConnectionsRefused.Add(1)
	if time.Since(*warned) > time.Minute {
		*warned = time.Now()
		r.log.Warn("refused a client connection, router.max_connections are open",
			"max_connections", max, "remote", remoteAddr(client),
			"meaning", "the connection was closed as it was accepted; the client sees it reset",
			"action", "raise router.max_connections if this load is expected, or find what is opening them")
	}
	return true
}
