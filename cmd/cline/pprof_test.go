package main

import (
	"compress/gzip"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// A blocking profile asked for records the waits made while it was being
// collected, though sampling is off the rest of the time.
func TestBlockProfileSamplesWhileAsked(t *testing.T) {
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
				waitedOnPurpose()
			}
		}
	}()
	srv := httptest.NewServer(sampledWhileAsked("block"))
	defer srv.Close()
	res, err := srv.Client().Get(srv.URL + "?seconds=1")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	// A delta profile comes as gzipped protobuf; function names are plain
	// strings in its string table.
	z, err := gzip.NewReader(res.Body)
	if err != nil {
		t.Fatalf("status %d, not a profile: %v", res.StatusCode, err)
	}
	body, _ := io.ReadAll(z)
	if !strings.Contains(string(body), "waitedOnPurpose") {
		t.Fatalf("the blocking profile has no wait from the window it was asked over (%d bytes)", len(body))
	}
	if sampling.block != 0 {
		t.Fatalf("sampling still counted on after the request: %d", sampling.block)
	}
}

//go:noinline
func waitedOnPurpose() {
	c := make(chan struct{})
	go func() { time.Sleep(3 * time.Millisecond); close(c) }()
	<-c
}
