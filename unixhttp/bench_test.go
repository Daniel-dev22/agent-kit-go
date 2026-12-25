package unixhttp

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// One dial (with the peer check at both ends) plus one request: the path a
// one-shot CLI pays. Uses only Listen and Client, so it runs on older tags too.
func BenchmarkDialRequest(b *testing.B) {
	p := filepath.Join(b.TempDir(), "s.sock")
	l, err := Listen(p, os.Getuid())
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") }))
	c := Client(p, time.Second)
	b.ReportAllocs()
	for b.Loop() {
		resp, err := c.Get("http://x/ping")
		if err != nil {
			b.Fatal(err)
		}
		resp.Body.Close()
		c.CloseIdleConnections()
	}
}
