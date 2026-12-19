package router

import (
	"bufio"
	"net"
)

// upstreamReadBuffer is what a fast tier connection reads ahead into.
//
// A reply was read in two system calls, the header and then the body, on
// every connection to the fast tier. Read through a buffer, a reply that fits
// it takes one. The shop mix's replies are a document or ten of them, and the
// write acknowledgements far smaller; a body larger than what is left of the
// buffer is read straight into the message, as before.
const upstreamReadBuffer = 8 << 10

// bufConn is a connection whose reads go through a buffer. Every read of a
// fast tier connection is wire.Read taking one whole message, and the protocol
// answers one request at a time, so nothing is left in the buffer between
// exchanges: a reply with more to come is the one exception, and the
// connection is thrown away when that happens.
type bufConn struct {
	net.Conn
	r *bufio.Reader
}

func (b *bufConn) Read(p []byte) (int, error) { return b.r.Read(p) }

func bufferedUpstream(c net.Conn) net.Conn {
	return &bufConn{Conn: c, r: bufio.NewReaderSize(c, upstreamReadBuffer)}
}
