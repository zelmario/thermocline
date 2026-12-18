package router

import (
	"bytes"

	"github.com/zelmario/thermocline/internal/meta"
	"github.com/zelmario/thermocline/internal/wire"
)

// touchesBookkeeping reports whether a client command names this system's own
// bookkeeping database, as its database or as any namespace it reaches: a
// $lookup or $unionWith source, an $out or $merge target, a bulkWrite's nsInfo,
// a rename's target.
//
// The bookkeeping is the router's, not the application's, and the proxy carried
// any command to it. A user holding readWriteAnyDatabase, which is an ordinary
// role for an application or a migration tool, could insert a session record
// with no user in it, which the feeder then reads as the warmer's own session,
// so every insert that session made was dropped as an echo: never mirrored to
// the archive and hidden from every other client's change stream. The same user
// could delete rows of the unique key registry and let two tiers hold the same
// key. Nothing in the application needs to reach these collections through the
// proxy; an operator reads them on the tiers directly.
//
// A command can only name the database if its bytes hold the name, so the walk
// runs only for the few that do, and the hot path pays one byte search.
func touchesBookkeeping(msg *wire.Message, name, db string) bool {
	if db == meta.DB {
		return true
	}
	if !bytes.Contains(msg.Body(), []byte(meta.DB)) {
		return false
	}
	cmd, err := msg.CommandDoc()
	if err != nil {
		return true
	}
	needs, readable, err := needsOf(msg, name, db, cmd)
	if !readable || err != nil {
		// A command the walk cannot read, holding the name somewhere in it, is
		// refused rather than guessed at. Its bytes held the name, which an
		// ordinary command almost never does.
		return true
	}
	for _, need := range needs {
		if !need.Cluster && need.DB == meta.DB {
			return true
		}
	}
	return false
}

// refuseBookkeeping answers a command that touches the bookkeeping the way
// mongod answers one the user may not run.
func (c *conn) refuseBookkeeping(msg *wire.Message, name, db string) error {
	c.r.Stats.Refused.Add(1)
	c.cls = ClassRefused
	c.log.Warn("refused a client command that reaches Thermocline's bookkeeping database",
		"command", name, "db", db, "bookkeeping", meta.DB)
	if msg.MoreToCome() {
		return nil
	}
	out, err := c.unauthorized(msg, "thermocline: "+meta.DB+" is Thermocline's own bookkeeping "+
		"and cannot be read or written through the proxy; connect to a tier directly to inspect it")
	if err != nil {
		return err
	}
	return c.send(out)
}
