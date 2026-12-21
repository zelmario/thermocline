package router

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/zelmario/thermocline/internal/meta"
)

// A fast tier rebuilt from the archive used to come back without the indexes
// the application declared, and for a unique index that is a constraint nobody
// enforces.
//
// Nothing builds an index on the archive, on purpose: an index describes the
// whole collection, and carrying every one of them there gives back most of what
// tiering buys. So the archive could rebuild a collection, its options and its
// documents, and not its indexes. Uniqueness across the tiers is enforced from
// the fast tier's own listing, and once the listing was gone neither tier
// enforced it. Measured by test/testrestore.sh before this: the registry
// restored with 200 claims for code_1, the fast tier rebuilt the way
// docs/operations.md says, and an insert duplicating an archived document's
// code was accepted.
//
// The definitions are small and the indexes are not, so this keeps the
// definitions. One row per index in the bookkeeping database on the archive,
// which is the tier that survives, holding the specification exactly as the
// fast tier listed it. A row is written for every index a client creates or
// changes, through this router or straight on the fast tier, and every start
// records what the fast tier holds. A row is removed only by a dropIndexes or a
// drop that came through this router, because that is the one place a removal
// is known to be the application's: a fast tier that lost its data looks, from a
// change stream or a listing, exactly like one whose indexes were dropped.
//
// Putting them back happens at start, beside the archive's own indexes and
// before the listener opens, for the reason ensureFastTierIndexes gives: a
// unique index built after a duplicate has been accepted is too late.

// indexDefsBudget bounds the bookkeeping a DDL command does after it has been
// applied. The command already happened, so this is never worth holding the
// client's reply for long.
const indexDefsBudget = 5 * time.Second

func (r *Router) indexDefs() *mongo.Collection {
	return r.cold.Database(meta.DB).Collection(meta.IndexDefs)
}

// declaredIndex is one index as the fast tier lists it, ready to send back to
// createIndexes.
type declaredIndex struct {
	name string
	spec bson.D
	// archiveUUID is the archive's collection the row was recorded beside,
	// nil when it was recorded before the archive held one.
	archiveUUID []byte
}

// fastTierIndexes lists one namespace's indexes on the fast tier, without _id_
// and without the two fields listIndexes adds that createIndexes refuses or
// ignores: v, which the server chooses, and ns, which 4.2 still reports.
func (r *Router) fastTierIndexes(ctx context.Context, ns string) ([]declaredIndex, error) {
	db, coll := splitNS(ns)
	cur, err := r.hot.Database(db).Collection(coll).Indexes().List(ctx)
	if err != nil {
		var ce mongo.CommandError
		if errors.As(err, &ce) && ce.Code == namespaceNotFound {
			return nil, nil
		}
		return nil, err
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()

	var out []declaredIndex
	for cur.Next(ctx) {
		var spec bson.D
		if bson.Unmarshal(cur.Current, &spec) != nil {
			continue
		}
		if idx := cleanSpec(spec); idx.name != "" && idx.name != "_id_" {
			out = append(out, idx)
		}
	}
	return out, cur.Err()
}

// cleanSpec drops what listIndexes reports and createIndexes should not be
// sent, and reads the name.
func cleanSpec(spec bson.D) declaredIndex {
	var idx declaredIndex
	for _, e := range spec {
		switch e.Key {
		case "v", "ns":
			continue
		case "name":
			idx.name, _ = e.Value.(string)
		}
		idx.spec = append(idx.spec, e)
	}
	return idx
}

// recordIndexDefs writes the fast tier's listing for one namespace.
//
// authoritative says whether an index missing from the listing has gone for
// good. Only a dropIndexes this router forwarded and saw succeed can say that;
// everything else adds and changes rows and never removes one, because a
// listing taken off a fast tier that lost its data is empty for the wrong
// reason, and the rows are the only copy left.
func (r *Router) recordIndexDefs(ctx context.Context, ns string, authoritative bool) {
	if !r.cfg.Manages(ns) {
		return
	}
	idxs, err := r.fastTierIndexes(ctx, ns)
	if err != nil {
		r.log.Debug("could not list the fast tier's indexes to record them", "ns", ns, "err", err)
		return
	}
	// Which collection on the archive these definitions belong to. A row
	// written before the archive held the collection carries none, and the
	// next record fills it in.
	uuid, uerr := r.archiveCollectionUUID(ctx, ns)
	names := make([]string, 0, len(idxs))
	for _, idx := range idxs {
		names = append(names, idx.name)
		set := bson.D{
			{Key: "ns", Value: ns},
			{Key: "name", Value: idx.name},
			{Key: "spec", Value: idx.spec},
		}
		update := bson.D{{Key: "$currentDate", Value: bson.D{{Key: "at", Value: true}}}}
		switch {
		case uuid != nil:
			set = append(set, bson.E{Key: "archiveUUID", Value: bson.Binary{Subtype: 4, Data: uuid}})
		case uerr == nil:
			// The archive holds no collection of this name now, so a uuid
			// left from an earlier one would place this index on a
			// collection it was never declared on. Measured: a collection
			// dropped and created again on the fast tier alone kept its
			// predecessor's stamp through every record after.
			update = append(update, bson.E{Key: "$unset", Value: bson.D{{Key: "archiveUUID", Value: ""}}})
		}
		update = append(update, bson.E{Key: "$set", Value: set})
		_, err := r.indexDefs().UpdateOne(ctx,
			bson.D{{Key: "_id", Value: bson.D{{Key: "ns", Value: ns}, {Key: "name", Value: idx.name}}}},
			update, options.UpdateOne().SetUpsert(true))
		if err != nil {
			r.log.Warn("could not record an index the application declared",
				"ns", ns, "index", idx.name, "err", err,
				"effect", "a fast tier rebuilt from the archive comes back without it",
				"action", "cline indexes --commands lists the fast tier's indexes; keep that output "+
					"with the backups")
			return
		}
	}
	if !authoritative {
		return
	}
	if _, err := r.indexDefs().DeleteMany(ctx, bson.D{
		{Key: "ns", Value: ns},
		{Key: "name", Value: bson.D{{Key: "$nin", Value: names}}},
	}); err != nil {
		r.log.Warn("could not forget an index the application dropped",
			"ns", ns, "err", err,
			"effect", "a fast tier rebuilt from the archive would get it back")
	}
}

// forgetIndexDefs removes every row for a collection the application dropped
// through this router.
func (r *Router) forgetIndexDefs(ctx context.Context, ns string) {
	if _, err := r.indexDefs().DeleteMany(ctx, bson.D{{Key: "ns", Value: ns}}); err != nil {
		r.log.Warn("could not forget the indexes of a dropped collection",
			"ns", ns, "err", err,
			"effect", "a collection created later under this name and found without them "+
				"at a router start gets them back")
	}
}

// noteIndexDefs keeps the rows in step with a DDL command this router forwarded
// and the fast tier applied.
//
// Synchronous, so two commands in a row cannot have their bookkeeping land in
// the other order, and bounded, because the command has already happened.
func (r *Router) noteIndexDefs(ctx context.Context, ns, cmd string) {
	rc, cancel := context.WithTimeout(context.WithoutCancel(ctx), indexDefsBudget)
	defer cancel()
	switch cmd {
	case "createIndexes", "collMod":
		r.recordIndexDefs(rc, ns, false)
	case "dropIndexes":
		r.recordIndexDefs(rc, ns, true)
	case "drop":
		r.forgetIndexDefs(rc, ns)
	}
}

// recordAllIndexDefs records every tiered namespace's listing, once per start.
//
// This is what covers the indexes no command told this router about: those
// created before the first router with this code started, and those created
// straight on a fast tier below 6.0, whose change stream cannot carry index DDL.
func (r *Router) recordAllIndexDefs(ctx context.Context) {
	for _, ns := range r.tieredNamespaces(ctx) {
		if ctx.Err() != nil {
			return
		}
		r.recordIndexDefs(ctx, ns, false)
	}
}

// stampIndexDefsEvery runs stampIndexDefs every period until ctx ends.
func (r *Router) stampIndexDefsEvery(ctx context.Context, period time.Duration) {
	t := time.NewTicker(period)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.stampIndexDefs(ctx)
		}
	}
}

// stampIndexDefs gives the archive's collection uuid to the rows recorded
// before the archive held their collection, once it does. A collection
// created through this router is on the fast tier first, and its indexes are
// recorded then; the feeder creates it on the archive moments later. Until a
// row is stamped, restoreIndexDefs cannot tell its collection from a later
// one of the same name, and it forgets a row it cannot place.
func (r *Router) stampIndexDefs(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, indexDefsBudget)
	defer cancel()
	nss, err := r.indexDefs().Distinct(ctx, "ns", bson.D{{Key: "archiveUUID", Value: bson.D{{Key: "$exists", Value: false}}}}).Raw()
	if err != nil {
		return
	}
	vals, err := nss.Values()
	if err != nil {
		return
	}
	for _, v := range vals {
		ns, ok := v.StringValueOK()
		if !ok || ctx.Err() != nil {
			continue
		}
		if uuid, err := r.archiveCollectionUUID(ctx, ns); err != nil || uuid == nil {
			continue
		}
		// What the fast tier declares now, stamped with the archive's
		// collection. A row for an index the fast tier no longer has stays
		// unstamped, and is forgotten if it is ever asked to restore.
		r.recordIndexDefs(ctx, ns, false)
	}
}

// restoreIndexDefs builds on the fast tier the indexes the application declared
// for one namespace and the fast tier no longer has, when the fast tier looks
// rebuilt.
//
// Rebuilt means it has none of them. Indexes the archive also carries do not
// count either way, because the Indexer has just built those from the archive's
// own listing. A fast tier holding some of the application's indexes and not
// others was not rebuilt, someone dropped those straight on the fast tier, and
// putting them back would undo a decision rather than repair a loss. That case
// is named and left alone.
func (r *Router) restoreIndexDefs(ctx context.Context, ns string) {
	if r.indexer == nil {
		return
	}
	recorded, err := r.recordedIndexDefs(ctx, ns)
	if err != nil {
		r.log.Debug("could not read the recorded index definitions", "ns", ns, "err", err)
		return
	}
	if len(recorded) == 0 {
		return
	}
	// Rows recorded beside another collection of this name on the archive
	// describe something that no longer exists. A fast tier rebuilt from the
	// archive comes back beside the same archive collection, and that is the
	// case this is for; a collection dropped and created again on both tiers
	// is a new collection, and putting its predecessor's indexes on it
	// refuses writes the application is entitled to. Measured in
	// testindexes before this: a collection dropped on both tiers and created
	// again got back a unique index from an earlier one, and an insert it
	// should have accepted was refused.
	current, err := r.archiveCollectionUUID(ctx, ns)
	if err != nil {
		r.log.Debug("could not read the archive's collection to restore its indexes", "ns", ns, "err", err)
		return
	}
	var live []declaredIndex
	var stale []string
	//
	// A row recorded while the archive held no collection of this name carries
	// no uuid, and stampIndexDefs gives it one within a minute of the
	// collection reaching the archive. So one still without a uuid, beside a
	// collection the archive holds now, belongs to a collection that never
	// got there: measured on the Docker test box, a suite's collection
	// dropped straight on both tiers and seeded again on the archive got back
	// an index a previous run had declared, and the application's own
	// createIndex for it then built nothing and sent no event.
	var unstamped []string
	for _, idx := range recorded {
		switch {
		case idx.archiveUUID == nil && current != nil:
			unstamped = append(unstamped, idx.name)
		case idx.archiveUUID != nil && !bytes.Equal(idx.archiveUUID, current):
			stale = append(stale, idx.name)
		default:
			live = append(live, idx)
		}
	}
	if len(unstamped) > 0 {
		if _, err := r.indexDefs().DeleteMany(ctx, bson.D{
			{Key: "ns", Value: ns},
			{Key: "name", Value: bson.D{{Key: "$in", Value: unstamped}}},
			{Key: "archiveUUID", Value: bson.D{{Key: "$exists", Value: false}}},
		}); err == nil {
			r.log.Info("forgot index definitions recorded before the archive held this collection",
				"ns", ns, "indexes", unstamped,
				"why", "the collection the archive holds now is not the one they were declared on, or it would have been stamped")
		}
	}
	if len(stale) > 0 {
		if _, err := r.indexDefs().DeleteMany(ctx, bson.D{
			{Key: "ns", Value: ns},
			{Key: "name", Value: bson.D{{Key: "$in", Value: stale}}},
			{Key: "archiveUUID", Value: bson.D{{Key: "$exists", Value: true}}},
		}); err == nil {
			r.log.Info("forgot index definitions recorded for an earlier collection of this name",
				"ns", ns, "indexes", stale,
				"why", "the archive's collection was dropped and created again since they were recorded")
		}
	}
	recorded = live
	if len(recorded) == 0 {
		return
	}
	db, coll := splitNS(ns)
	onArchive := map[string]bool{}
	cold, err := listIndexFields(ctx, r.cold, db, coll)
	if err != nil {
		r.log.Debug("could not list the archive's indexes", "ns", ns, "err", err)
		return
	}
	for _, idx := range cold {
		onArchive[idx.name] = true
	}
	fast, err := r.fastTierIndexes(ctx, ns)
	if err != nil {
		r.log.Debug("could not list the fast tier's indexes", "ns", ns, "err", err)
		return
	}
	onFast := map[string]bool{}
	for _, idx := range fast {
		onFast[idx.name] = true
	}

	var missing []declaredIndex
	var kept []string
	for _, idx := range recorded {
		switch {
		case onArchive[idx.name]:
		case onFast[idx.name]:
			kept = append(kept, idx.name)
		default:
			missing = append(missing, idx)
		}
	}
	if len(missing) == 0 {
		return
	}
	names := make([]string, len(missing))
	for i, idx := range missing {
		names[i] = idx.name
	}
	sort.Strings(names)
	if len(kept) > 0 {
		r.log.Warn("the fast tier lacks indexes the application declared, and holds others, so "+
			"they were dropped there rather than lost",
			"ns", ns, "missing", names, "present", kept,
			"effect", "a unique index among them is a constraint no tier enforces",
			"action", "create them again through the router, or drop them through the router so "+
				"they are forgotten")
		return
	}

	specs := make([]bson.D, len(missing))
	for i, idx := range missing {
		specs[i] = idx.spec
	}
	var built []string
	if err := r.indexer.Create(ctx, ns, specs); err == nil {
		built = names
	} else {
		// One at a time, for the reason Indexer.build gives: mongod refuses the
		// whole batch for one bad member.
		for _, idx := range missing {
			if err := r.indexer.Create(ctx, ns, []bson.D{idx.spec}); err != nil {
				r.log.Error("could not put back an index the application declared",
					"ns", ns, "index", idx.name, "err", err,
					"effect", "if it is unique, no tier enforces that constraint",
					"action", "create it through the router, which walks both tiers and names "+
						"any duplicates that got in")
				continue
			}
			built = append(built, idx.name)
		}
		sort.Strings(built)
	}
	if len(built) == 0 {
		return
	}
	// The listing this router cached, if any, predates the build.
	r.staleIndexes(ns)
	r.log.Info("put back the indexes the application declared on a rebuilt fast tier",
		"ns", ns, "indexes", built,
		"why", "the fast tier holds none of them and the archive's bookkeeping recorded them",
		"note", "a unique index enforces itself on the fast tier, and across the tiers through "+
			"the key registry: restore it from its dump, or run cline keys --rebuild")
}

// recordedIndexDefs reads the rows for one namespace.
func (r *Router) recordedIndexDefs(ctx context.Context, ns string) ([]declaredIndex, error) {
	cur, err := r.indexDefs().Find(ctx, bson.D{{Key: "ns", Value: ns}},
		options.Find().SetSort(bson.D{{Key: "name", Value: 1}}))
	if err != nil {
		return nil, err
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()
	var out []declaredIndex
	for cur.Next(ctx) {
		var row struct {
			Name string      `bson:"name"`
			Spec bson.D      `bson:"spec"`
			UUID bson.Binary `bson:"archiveUUID"`
		}
		if cur.Decode(&row) != nil || row.Name == "" || len(row.Spec) == 0 {
			continue
		}
		out = append(out, declaredIndex{name: row.Name, spec: row.Spec, archiveUUID: row.UUID.Data})
	}
	return out, cur.Err()
}

// archiveCollectionUUID reads the uuid the archive gave one collection, nil
// when the archive does not hold it.
func (r *Router) archiveCollectionUUID(ctx context.Context, ns string) ([]byte, error) {
	db, coll := splitNS(ns)
	cur, err := r.cold.Database(db).ListCollections(ctx, bson.D{{Key: "name", Value: coll}})
	if err != nil {
		return nil, err
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()
	if !cur.Next(ctx) {
		return nil, cur.Err()
	}
	if _, data, ok := cur.Current.Lookup("info", "uuid").BinaryOK(); ok {
		return data, nil
	}
	return nil, nil
}
