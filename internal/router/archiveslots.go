package router

import (
	"context"
	"time"
)

// acquireArchiveRead holds one of router.archive_read_concurrency slots for an
// application read that goes to the archive, and returns what gives it back.
// With no bound configured it holds nothing.
//
// The archive is the cluster the data outgrew, and it serves two things at
// once: the reads the fast tier cannot answer and the feeder's mirroring of
// every write. Both queue on the same disk. Unbounded, the reads win by
// number, mirroring falls behind, and every read that needs the archive fresh
// waits for it: on the Docker test box with the archive held to 1,000 IOPS,
// 256 workers saw a read p99 of 2.5 to 5.0 seconds. A bound keeps the excess
// waiting here instead, where it costs only the reads themselves.
//
// It covers the application's reads, a point read and a query that falls
// through, and nothing else. Capping the router's whole archive pool did the
// same for reads and made writes pay: an insert asks the archive whether its
// _id is taken, and queued behind the reads its average went from 35 to 197ms.
//
// Waiting is bounded by ctx, as the read itself would have been.
func (r *Router) acquireArchiveRead(ctx context.Context) (release func(), err error) {
	if r.archiveReads == nil {
		return func() {}, nil
	}
	select {
	case r.archiveReads <- struct{}{}:
		return r.releaseArchiveRead, nil
	default:
	}
	from := time.Now()
	r.Stats.ArchiveReadsQueued.Add(1)
	select {
	case r.archiveReads <- struct{}{}:
		r.Stats.ArchiveReadQueueNanos.Add(int64(time.Since(from)))
		return r.releaseArchiveRead, nil
	case <-ctx.Done():
		r.Stats.ArchiveReadQueueNanos.Add(int64(time.Since(from)))
		return nil, ctx.Err()
	}
}

func (r *Router) releaseArchiveRead() { <-r.archiveReads }
