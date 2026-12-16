// Command cline runs the Thermocline daemons.
//
//	cline run --config /etc/cline.yaml
//
// One binary. run starts every daemon in one process, in order (see run.go),
// and each has its own subcommand for running them apart.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"

	"github.com/zelmario/thermocline/internal/config"
	"github.com/zelmario/thermocline/internal/evictor"
	"github.com/zelmario/thermocline/internal/feeder"
	"github.com/zelmario/thermocline/internal/pairing"
	"github.com/zelmario/thermocline/internal/primarywatch"
	"github.com/zelmario/thermocline/internal/router"
	"github.com/zelmario/thermocline/internal/tierver"
	"github.com/zelmario/thermocline/internal/warmer"
)

const usage = `cline - storage tiering for MongoDB

Usage:
  cline adopt    --hot URI --cold URI [--fast-size SIZE | --keep AGE] [--out FILE]
                                          read the cluster you have and write the
                                          cline.yaml that tiers it, then run
                                          preflight on it; writes to neither tier
  cline run      --config FILE            everything below in one process, in order:
                                          the feeder, the router once mirroring is
                                          caught up, the unique keys, the evictor
                                          and the warmer
  cline feeder   --config FILE            mirror writes from the fast tier into the archive
  cline evictor  --config FILE [--dry-run] [--once]
                                          remove documents the archive already holds
  cline warmer   --config FILE [--dry-run]
                                          fill the fast tier from the archive
  cline router   --config FILE            serve both tiers on one address
  cline watermark --config FILE [--ns NS] [--clear | --complete-all | --complete-from T]
                                          show or edit what the fast tier claims to hold
  cline indexes  --config FILE [--ns NS]
                                          compare both tiers' indexes, so a
                                          read that falls through is not left
                                          scanning the archive
  cline cache    --config FILE [--top N] [--ns NS]
                                          which queries would be worth caching,
                                          and for how long, from what the router
                                          has watched go past
  cline keys     --config FILE [--rebuild]
                                          unique keys that must survive eviction
  cline pause    --config FILE [--reason WHY]
                                          stop the evictor removing anything, for
                                          as long as the archive cannot be
                                          trusted, such as while it is restored
  cline resume   --config FILE            let the evictor remove again
  cline preflight --config FILE
                                          whether a pair is fit to tier, without
                                          writing to either: the checks a router
                                          runs at startup, and none of the
                                          building it does
  cline backfill --config FILE [--ns NS] [--apply] [--clear-checkpoint] [--force]
                                          close the hole a stopped feeder left:
                                          copy the fast tier's documents into the
                                          archive, and mark the ones it holds
                                          that the application deleted while
                                          nothing was mirroring
  cline rollback --config FILE [--ns NS] [--clear] [--force]
                                          count, and then remove, the documents
                                          the archive holds marked deleted, so it
                                          can be read directly again
  cline version

The feeder, evictor, warmer and router, and keys, preflight and watermark,
take --log-file PATH to append logs to a file instead of stderr, overriding
log.file in the config. Rotate it with logrotate and send SIGHUP; the daemon
reopens the file, and every other subcommand ignores the signal.

The feeder must be running before the evictor will remove anything.
`

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	// The shipped logrotate configuration sends SIGHUP to every process whose
	// command line starts with the binary, and Go ends a process on an
	// unhandled one. setupLogging catches it for the subcommands that write a
	// log file; indexes and cache, run by an operator during a rotation, were
	// killed by it. Ignored here, and caught again wherever it is wanted.
	signal.Ignore(syscall.SIGHUP)
	if len(os.Args) < 2 {
		fmt.Print(usage)
		return errors.New("no subcommand given")
	}

	switch os.Args[1] {
	case "run":
		return runAll(os.Args[2:])
	case "feeder":
		return runFeeder(os.Args[2:])
	case "evictor":
		return runEvictor(os.Args[2:])
	case "warmer":
		return runWarmer(os.Args[2:])
	case "router":
		return runRouter(os.Args[2:])
	case "watermark":
		return runWatermark(os.Args[2:])
	case "keys":
		return runKeys(os.Args[2:])
	case "pause":
		return runPause(os.Args[2:], true)
	case "resume":
		return runPause(os.Args[2:], false)
	case "preflight":
		return runPreflight(os.Args[2:])
	case "adopt":
		return runAdopt(os.Args[2:])
	case "indexes":
		return runIndexes(os.Args[2:])
	case "cache":
		return runCache(os.Args[2:])
	case "rollback":
		return runRollback(os.Args[2:])
	case "pairing":
		return runPairing(os.Args[2:])
	case "backfill":
		return runBackfill(os.Args[2:])
	case "version":
		fmt.Println("cline " + version)
		return nil
	case "-h", "--help", "help":
		fmt.Print(usage)
		return nil
	default:
		fmt.Print(usage)
		return fmt.Errorf("unknown subcommand %q", os.Args[1])
	}
}

func runFeeder(args []string) error {
	fs := flag.NewFlagSet("feeder", flag.ExitOnError)
	path := fs.String("config", "/etc/cline.yaml", "path to cline.yaml")
	logPath := fs.String("log-file", "", "append logs here instead of stderr, overriding log.file")
	verbose := fs.Bool("v", false, "log every batch written")
	pprofAddr := fs.String("pprof", "", "serve Go's profiler here, as router.pprof does for the router (keep it on localhost)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}

	log, closeLog, err := setupLogging(*logPath, cfg, *verbose)
	if err != nil {
		return err
	}
	defer closeLog()
	warnAboutWindows(log, cfg)
	logStartup(log, cfg, *path, "feeder")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Mirroring that falls behind with the archive idle is the feeder's own
	// time, and only a profile of it says where.
	if *pprofAddr != "" {
		go servePprof(ctx, *pprofAddr, log)
	}

	fastPrimary := primarywatch.New()
	hot, err := connect(ctx, cfg.Hot.URI, "hot", fastPrimary.Monitor())
	if err != nil {
		return err
	}
	defer disconnect(hot, log)

	coldPrimary := primarywatch.New()
	cold, err := connect(ctx, cfg.Cold.URI, "cold", coldPrimary.Monitor())
	if err != nil {
		return err
	}
	defer disconnect(cold, log)
	warnColdShape(log)

	if err := tierver.Check(ctx, hot, cold, cfg.AllowVersionSkew, log); err != nil {
		return err
	}
	if err := pairing.Check(ctx, hot, cold, log); err != nil {
		return err
	}

	log.Info("connected to both tiers", "feeder", cfg.Feeder.ID)

	f := feeder.New(hot, cold, cfg.Feeder, log).WatchPrimary(fastPrimary).WatchArchivePrimary(coldPrimary)
	if cfg.Feeder.StreamFrom == "secondary" {
		stream, err := connect(ctx, cfg.Hot.URI, "hot", secondaryPreferred, appSuffix("stream"))
		if err != nil {
			return err
		}
		defer disconnect(stream, log)
		f.WithStream(stream)
	}
	if err := f.Run(ctx); err != nil {
		return fatal(log, "feeder", err)
	}
	log.Info("feeder stopped", "lag_at_exit", f.Lag().Round(time.Millisecond))
	return nil
}

func runEvictor(args []string) error {
	fs := flag.NewFlagSet("evictor", flag.ExitOnError)
	path := fs.String("config", "/etc/cline.yaml", "path to cline.yaml")
	dryRun := fs.Bool("dry-run", false, "report what would be removed, remove nothing")
	once := fs.Bool("once", false, "run one sweep and exit")
	every := fs.Duration("every", 5*time.Minute, "pause between sweeps when running continuously")
	healthWait := fs.Duration("health-timeout", 2*time.Minute,
		"with --once, give up if the cluster stays unfit to evict for this long")
	logPath := fs.String("log-file", "", "append logs here instead of stderr, overriding log.file")
	verbose := fs.Bool("v", false, "log every batch")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	if len(cfg.Evictor.Rules) == 0 {
		return errors.New("evictor.rules is empty, there is nothing to remove")
	}

	log, closeLog, err := setupLogging(*logPath, cfg, *verbose)
	if err != nil {
		return err
	}
	defer closeLog()
	warnAboutWindows(log, cfg)
	logStartup(log, cfg, *path, "evictor")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	hot, err := connect(ctx, cfg.Hot.URI, "hot")
	if err != nil {
		return err
	}
	defer disconnect(hot, log)

	cold, err := connect(ctx, cfg.Cold.URI, "cold")
	if err != nil {
		return err
	}
	defer disconnect(cold, log)
	warnColdShape(log)

	if err := tierver.Check(ctx, hot, cold, cfg.AllowVersionSkew, log); err != nil {
		return err
	}
	if err := pairing.Check(ctx, hot, cold, log); err != nil {
		return err
	}

	e := evictor.New(hot, cold, cfg.Evictor, *dryRun, log)
	if *once {
		// A one-shot sweep has to return. Waiting forever for the cluster to
		// become healthy is right for a daemon and wrong for a command.
		e.SetMaxHealthWait(*healthWait)
		stats, err := e.RunOnce(ctx)
		log.Info("sweep complete", stats.LogArgs()...)
		if err != nil {
			return fatal(log, "evictor", err)
		}
		return nil
	}
	if err := e.Run(ctx, *every); err != nil {
		return fatal(log, "evictor", err)
	}
	return nil
}

func runWarmer(args []string) error {
	fs := flag.NewFlagSet("warmer", flag.ExitOnError)
	path := fs.String("config", "/etc/cline.yaml", "path to cline.yaml")
	dryRun := fs.Bool("dry-run", false, "report what would be copied, copy nothing")
	logPath := fs.String("log-file", "", "append logs here instead of stderr, overriding log.file")
	verbose := fs.Bool("v", false, "log every batch")
	withoutFeeder := fs.Bool("without-feeder", false,
		"warm without waiting for mirroring to reach the fast tier; only when nothing is deleting documents")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	if len(cfg.Warmer.Rules) == 0 {
		return errors.New("warmer.rules is empty, there is nothing to fill")
	}

	log, closeLog, err := setupLogging(*logPath, cfg, *verbose)
	if err != nil {
		return err
	}
	defer closeLog()
	warnAboutWindows(log, cfg)
	logStartup(log, cfg, *path, "warmer")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	hot, err := connect(ctx, cfg.Hot.URI, "hot")
	if err != nil {
		return err
	}
	defer disconnect(hot, log)

	cold, err := connect(ctx, cfg.Cold.URI, "cold")
	if err != nil {
		return err
	}
	defer disconnect(cold, log)
	warnColdShape(log)

	if err := tierver.Check(ctx, hot, cold, cfg.AllowVersionSkew, log); err != nil {
		return err
	}
	if err := pairing.Check(ctx, hot, cold, log); err != nil {
		return err
	}

	// The warmer waits, batch by batch, for mirroring to reach what the fast
	// tier has written, because a document deleted a moment ago is still live
	// in the archive and copying it up would undo the delete. With no feeder
	// running that wait never ends, which is right: a warm with nothing
	// mirroring deletes can resurrect them. --without-feeder is for the
	// operator who knows nothing is deleting, a fast tier being refilled with
	// the application stopped, and it says so every time.
	feederID := cfg.Feeder.ID
	if *withoutFeeder {
		feederID = ""
		log.Warn("warming without waiting for mirroring",
			"effect", "a document deleted on the fast tier and not yet tombstoned in the archive "+
				"will be copied back, undoing the delete",
			"when", "only with nothing deleting documents, such as a fast tier refilled with the application stopped")
	}
	w := warmer.New(hot, cold, cfg.Warmer, cfg.Feeder.UnannouncedDeletes, feederID, *dryRun, log)
	stats, err := w.Run(ctx)
	log.Info("warm complete", stats.LogArgs()...)
	if err != nil {
		return fatal(log, "warmer", err)
	}
	return nil
}

func runRouter(args []string) error {
	fs := flag.NewFlagSet("router", flag.ExitOnError)
	path := fs.String("config", "/etc/cline.yaml", "path to cline.yaml")
	listen := fs.String("listen", "", "override router.listen")
	logPath := fs.String("log-file", "", "append logs here instead of stderr, overriding log.file")
	verbose := fs.Bool("v", false, "log every routing decision")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	if *listen != "" {
		cfg.Router.Listen = *listen
	}

	log, closeLog, err := setupLogging(*logPath, cfg, *verbose)
	if err != nil {
		return err
	}
	defer closeLog()
	warnAboutWindows(log, cfg)
	logStartup(log, cfg, *path, "router")
	tuneRouterGC(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	fastPrimary := primarywatch.New()
	hot, err := connect(ctx, cfg.Hot.URI, "hot", fastPrimary.Monitor())
	if err != nil {
		return err
	}
	defer disconnect(hot, log)

	primary := router.NewPrimaryWatch()
	cold, err := connect(ctx, cfg.Cold.URI, "cold", primary.Monitor())
	if err != nil {
		return err
	}
	defer disconnect(cold, log)
	warnColdShape(log)

	warnIfArchiveReadPreferenceIgnored(cfg.Cold.URI, log)

	r := router.New(hot, cold, cfg.Router, log).WatchArchivePrimary(primary).WatchFastPrimary(fastPrimary)
	if cfg.Router.LiveCache.Enabled && cfg.Router.LiveCache.StreamFrom == "secondary" {
		stream, err := connect(ctx, cfg.Hot.URI, "hot", secondaryPreferred, appSuffix("live"))
		if err != nil {
			return err
		}
		defer disconnect(stream, log)
		r.WithLiveStream(stream)
	}
	go reportRouterStats(ctx, r, log)
	if cfg.Router.Dashboard != "" {
		go func() {
			if derr := r.ServeDashboard(ctx, cfg.Router.Dashboard); derr != nil {
				// A dashboard that cannot bind is not a reason to stop routing
				// traffic. It is a reason to say so loudly.
				log.Error("dashboard stopped", "err", derr)
			}
		}()
	}
	if cfg.Router.Pprof != "" {
		go servePprof(ctx, cfg.Router.Pprof, log)
	}
	if err := r.Listen(ctx); err != nil {
		return fatal(log, "router", err)
	}
	return nil
}

// reportRouterStats logs the counters an operator watches. Copy-up rate says
// whether the eviction boundary is cut too deep; refused says whether queries
// are reaching past what the fast tier holds.
func reportRouterStats(ctx context.Context, r *router.Router, log *slog.Logger) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if r.Stats.Commands.Load() == 0 {
				continue
			}
			log.Info("router",
				"commands", r.Stats.Commands.Load(),
				"read_misses", r.Stats.ReadMisses.Load(),
				"write_misses", r.Stats.WriteMisses.Load(),
				"copied_up", r.Stats.CopiedUp.Load(),
				"incomplete", r.Stats.Incomplete.Load(),
				"from_archive", r.Stats.Archived.Load(),
				"stale_reads", r.Stats.StaleReads.Load(),
				"txn_replays", r.Stats.TxnReplays.Load(),
				"refused", r.Stats.Refused.Load(),
				"clients", r.Stats.ClientsOpen.Load())
		}
	}
}

// fatal records why a daemon stopped, through the logger rather than only on
// stderr.
//
// main prints the returned error to stderr, and stderr is not where the logs
// go once log.file or --log-file is set. A feeder halting on an unannounced
// delete would end its log file mid-sentence and say nothing about why, which
// defeats the point of a policy whose whole job is to stop and alert.
func fatal(log *slog.Logger, what string, err error) error {
	log.Error(what+" stopped", "err", err)
	return err
}

// warnIfArchiveReadPreferenceIgnored says that a read preference on cold.uri
// does not do what it looks like it does.
//
// It is the natural thing to reach for when adopting a large cluster: during
// the adoption most reads fall through to the archive, which is the production
// cluster being relieved, and sending them to its secondaries instead of its
// primary is exactly the kind of thing an operator does. Measured with
// readPreference=secondaryPreferred on cold.uri: the fallback read was served
// by the archive's primary anyway.
//
// It is ignored because archive reads are issued as commands, and the driver
// runs a command against the primary whatever the client's preference says.
// Keeping it that way is deliberate rather than an oversight: the freshness
// barrier waits for the feeder to have written to the archive, which means its
// primary, and a secondary is behind that by a lag nothing here measures. A
// read served there could miss a write that has already been acknowledged.
//
// So the setting stays ignored and stops being silent.
func warnIfArchiveReadPreferenceIgnored(uri string, log *slog.Logger) {
	cs, err := connstring.ParseAndValidate(uri)
	if err != nil || cs.ReadPreference == "" {
		return
	}
	if strings.EqualFold(cs.ReadPreference, "primary") {
		return
	}
	log.Warn("the read preference on cold.uri is ignored",
		"read_preference", cs.ReadPreference,
		"meaning", "reads that fall through are served by the archive's primary whatever this says, "+
			"because they are issued as commands",
		"why", "the freshness barrier waits for mirroring to reach the archive's primary, and a "+
			"secondary is behind that by a lag nothing measures, so a read served there could "+
			"miss a write that has already been acknowledged")
}

// secondaryPreferred is a connect option for a client whose reads should go to
// a secondary when one is up: the live cache's change stream, and the
// feeder's.
var secondaryPreferred = connectOption(func(o *options.ClientOptions) {
	o.SetReadPreference(readpref.SecondaryPreferred())
})

// connectOption is an option for connect.
type connectOption func(*options.ClientOptions)

// appSuffix names a client of a process apart from the process's other ones,
// in the appName the servers see. See appName.
type appSuffix string

// appName is what the servers see this client as: cline and the command, so
// that $currentOp, the profiler and the logs on either tier tell the router's
// load from the feeder's and the evictor's. They all said "cline", and the
// fast tier's extra work under Thermocline could be measured but not
// attributed to anything.
func appName(suffix appSuffix) string {
	name := "cline"
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		name += "-" + os.Args[1]
	}
	if suffix != "" {
		name += "-" + string(suffix)
	}
	return name
}

// connect takes the monitors that watch the tier's topology, and options of
// its own.
// topologyMonitors hands each topology change to every monitor, since a client
// takes one. Only TopologyDescriptionChanged is used here.
func topologyMonitors(ms []*event.ServerMonitor) *event.ServerMonitor {
	if len(ms) == 1 {
		return ms[0]
	}
	return &event.ServerMonitor{TopologyDescriptionChanged: func(e *event.TopologyDescriptionChangedEvent) {
		for _, m := range ms {
			if m.TopologyDescriptionChanged != nil {
				m.TopologyDescriptionChanged(e)
			}
		}
	}}
}

func connect(ctx context.Context, uri, name string, extra ...any) (*mongo.Client, error) {
	opts := options.Client().ApplyURI(uri).SetAppName(appName(""))
	var monitors []*event.ServerMonitor
	for _, x := range extra {
		switch x := x.(type) {
		case appSuffix:
			opts.SetAppName(appName(x))
		case *event.ServerMonitor:
			monitors = append(monitors, x)
		case connectOption:
			x(opts)
		}
	}
	if len(monitors) > 0 {
		opts.SetServerMonitor(topologyMonitors(monitors))
	}
	client, err := mongo.Connect(opts)
	if err != nil {
		return nil, fmt.Errorf("connect to %s tier: %w", name, err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx, readpref.Primary()); err != nil {
		return nil, fmt.Errorf("ping %s tier: %w", name, err)
	}

	// A sharded fast tier is refused here rather than discovered later.
	//
	// Everything this system does to a fast tier assumes a replica set. The
	// router proxies bytes to one primary address, which a mongos does not
	// report: measured, its hello answers {msg: "isdbgrid", isWritablePrimary:
	// true} and nothing else, so the router failed to start with "fast tier
	// reported no primary address", which is true and says nothing about the
	// cause. The daemons were worse off, because they started.
	//
	// Every reading the evictor holds itself back on comes from a replica set.
	// Measured against a mongos: replSetGetStatus is "not supported through
	// mongos", the local database cannot be reached at all so there is no oplog
	// window, and serverStatus carries no wiredTiger section so neither cache
	// dirty nor write tickets exist. A reading that cannot be taken does not
	// block, so four of the five backoffs quietly did nothing: a dry run with
	// candidates reported would_evict=5 and backoffs=0 on a cluster it could
	// tell nothing about.
	//
	// So this says no, with the reason. Supporting a sharded fast tier is a
	// feature, and the first thing it needs is health readings that mean
	// something there.
	// The archive is not refused for its shape, and is told about.
	//
	// The supported shape is a replica set on both tiers. A sharded archive was
	// built once and it worked, which is why it is not refused: nothing the
	// daemons hold themselves back on is read from the archive, so the health
	// readings a mongos cannot give are never asked of it, and it only ever
	// receives ordinary queries and writes. A standalone archive is the same
	// story, since nothing tails it and it needs no oplog.
	//
	// Neither is tested, and "not refused" was indistinguishable from
	// "supported" from the outside. It says so once at startup now.
	if name == "cold" {
		if kind, herr := kindOfTier(pingCtx, client); herr == nil {
			switch kind {
			case tierMongos:
				coldShapeWarning = "the archive is a mongos. The supported shape is a replica set " +
					"on both tiers: a sharded archive is not refused, because nothing the daemons " +
					"hold themselves back on is read from the archive, but nothing here is tested " +
					"against one either"
			case tierStandalone:
				coldShapeWarning = "the archive is a standalone mongod. The supported shape is a " +
					"replica set on both tiers: nothing tails the archive so it needs no oplog, " +
					"which is why this is not refused, but a standalone has no majority to write " +
					"to and nothing here is tested against one"
			}
		}
	}

	if name == "hot" {
		kind, herr := kindOfTier(pingCtx, client)
		switch {
		case herr != nil:
			// Unreadable rather than wrong: say so and let the caller decide.
			return nil, fmt.Errorf("ask the fast tier what it is: %w", herr)
		case kind == tierMongos:
			return nil, fmt.Errorf("the fast tier is a mongos, and sharded fast tiers are not supported: " +
				"this proxies to one primary address, which a mongos does not have, and every health " +
				"reading the evictor pauses on is a replica set's. Point cline at a replica set")
		case kind == tierStandalone:
			// A standalone has no oplog, so no change stream, so nothing to
			// mirror from: the feeder used to sit there retrying and the router
			// stopped with "fast tier reported no primary address", which is
			// true and explains nothing. One member is enough, and that is what
			// the development pair is.
			return nil, fmt.Errorf("the fast tier is a standalone mongod, and this needs a replica set: " +
				"the feeder mirrors from a change stream and a standalone has no oplog to open one on. " +
				"A single-member replica set is enough. Run rs.initiate() on it, or start it with --replSet")
		}
	}
	return client, nil
}

// coldShapeWarning is what to say about the archive's shape, if anything, set
// by connect. Empty when it is a replica set, which is the supported shape.
var coldShapeWarning string

// warnColdShape says so when the archive is not a replica set.
//
// Called after the archive is open rather than beside the other startup
// warnings, because those run before anything has connected. The first version
// of this sat there and reported nothing for exactly that reason, and a
// warning that never fires is worse than no warning at all.
func warnColdShape(log *slog.Logger) {
	if coldShapeWarning == "" {
		return
	}
	log.Warn("the archive is not a replica set",
		"detail", coldShapeWarning,
		"action", "use a replica set on both tiers, or accept that this shape is untested")
}

// tierKind is what a connection landed on, which decides whether this can work
// against it at all.
type tierKind int

const (
	tierReplicaSet tierKind = iota
	tierMongos
	tierStandalone
)

// tierKind asks the server what it is.
//
// mongos says so in hello with msg: "isdbgrid", which is the same field a
// driver reads to decide it is talking to a sharded cluster. A replica set
// member names its set in setName. Anything else is a standalone.
func kindOfTier(ctx context.Context, client *mongo.Client) (tierKind, error) {
	var hello struct {
		Msg     string `bson:"msg"`
		SetName string `bson:"setName"`
	}
	if err := client.Database("admin").
		RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return tierReplicaSet, err
	}
	switch {
	case hello.Msg == "isdbgrid":
		return tierMongos, nil
	case hello.SetName == "":
		return tierStandalone, nil
	default:
		return tierReplicaSet, nil
	}
}

func disconnect(client *mongo.Client, log *slog.Logger) {
	if err := client.Disconnect(context.Background()); err != nil {
		log.Warn("disconnect failed", "err", err)
	}
}

// warnAboutWindows says so when a warm window reaches past its own eviction
// cutoff.
//
// Every daemon that reads a config says it, not only the two that act on those
// rules, because an operator reading one log should not have to know which
// component owns the contradiction. See config.WindowWarnings for what it costs
// and why it is not refused.
func warnAboutWindows(log *slog.Logger, cfg config.Config) {

	for _, w := range cfg.FeederIDWarnings() {
		log.Warn("the evictor is pointed at a feeder this config does not describe",
			"detail", w,
			"effect", "the mirroring lag gate finds no checkpoint under that id, so eviction "+
				"pauses on every pass and nothing is ever removed",
			"action", "leave evictor.feeder_id out to take it from feeder.id, or set it to the id "+
				"of the feeder that is actually running")
	}
	for _, w := range cfg.AgeFieldWarnings() {
		log.Warn("a namespace is aged two different ways",
			"detail", w,
			"effect", "the evictor and the warmer select different documents, and the router cannot "+
				"tell which of the two a completeness claim is measured in, so every bounded query "+
				"on this namespace is answered by the archive")
	}
	for _, w := range cfg.WindowWarnings() {
		log.Warn("a warm window reaches past its own eviction cutoff",
			"detail", w,
			"effect", "the same documents are copied up and removed again for as long as both run",
			"note", "answers stay correct; the evictor narrows the completeness claim before it "+
				"removes, and the warmer checks the fast tier still holds a window before claiming it")
	}
}
