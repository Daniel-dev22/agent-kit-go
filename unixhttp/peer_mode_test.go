package unixhttp

import (
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// serveMode serves on a ListenMode socket and counts the requests that reached
// the handler, so a refusal can be shown to have happened before any byte.
func serveMode(t *testing.T, path string, uid int, mode os.FileMode) *atomic.Int64 {
	t.Helper()
	l, err := ListenMode(path, uid, mode)
	if err != nil {
		t.Fatal(err)
	}
	var hits atomic.Int64
	go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		io.WriteString(w, "ok")
	}))
	t.Cleanup(func() { l.Close() })
	return &hits
}

func get(c *http.Client) error {
	resp, err := c.Get("http://x/ping")
	if err != nil {
		return err
	}
	_, err = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return err
}

func TestListenModeExactUnderAnyUmask(t *testing.T) {
	for _, mask := range []int{0, 0o077, 0o777} {
		for _, mode := range []os.FileMode{0o600, 0o660} {
			p := filepath.Join(t.TempDir(), "s.sock")
			old := unix.Umask(mask)
			l, err := ListenMode(p, os.Getuid(), mode)
			after := unix.Umask(old)
			if err != nil {
				t.Fatalf("umask %o mode %o: %v", mask, mode, err)
			}
			fi, err := os.Stat(p)
			l.Close()
			if err != nil || fi.Mode().Perm() != mode {
				t.Fatalf("umask %o: mode %v err %v, want %v", mask, fi.Mode().Perm(), err, mode)
			}
			if after != mask {
				t.Fatalf("umask not restored: %o, want %o", after, mask)
			}
		}
	}
}

// A refused ListenMode must not remove a stale socket: it refuses first.
func TestListenModeRefusesBeforeTouchingPath(t *testing.T) {
	p := filepath.Join(t.TempDir(), "s.sock")
	l, err := net.Listen("unix", p)
	if err != nil {
		t.Fatal(err)
	}
	l.(*net.UnixListener).SetUnlinkOnClose(false)
	l.Close()
	cases := []struct {
		uid  int
		mode os.FileMode
	}{
		{-1, 0o660},
		{os.Getuid(), 0},
		{os.Getuid(), 0o060},
		{os.Getuid(), 0o400},
		{os.Getuid(), 0o666},
		{os.Getuid(), 0o662},
		{os.Getuid(), 0o700},
		{os.Getuid(), fs.ModeSetgid | 0o660},
	}
	for _, c := range cases {
		if got, err := ListenMode(p, c.uid, c.mode); err == nil {
			got.Close()
			t.Fatalf("uid %d mode %v must be refused", c.uid, c.mode)
		}
		if _, err := os.Lstat(p); err != nil {
			t.Fatalf("uid %d mode %v removed the socket: %v", c.uid, c.mode, err)
		}
	}
}

// A group-accessible socket still admits only the configured uid.
func TestListenModeWrongPeerNeverReachesHandler(t *testing.T) {
	p := filepath.Join(t.TempDir(), "s.sock")
	hits := serveMode(t, p, os.Getuid()+1, 0o660)
	if err := get(Client(p, time.Second)); err == nil {
		t.Fatal("a peer with the wrong uid must be refused")
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("handler reached %d times", n)
	}
}

// A refused peer is closed and Accept keeps waiting: returning an error instead
// would end the caller's http.Serve, letting any connecting peer stop the server.
func TestRefusalDoesNotEndAccept(t *testing.T) {
	p := filepath.Join(t.TempDir(), "s.sock")
	l, err := ListenMode(p, os.Getuid()+1, 0o660)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		c, err := l.Accept()
		if err == nil {
			c.Close()
		}
		done <- err
	}()
	for range 2 {
		c, err := net.Dial("unix", p)
		if err != nil {
			t.Fatal(err)
		}
		c.SetDeadline(time.Now().Add(time.Second))
		if _, err := c.Read(make([]byte, 1)); err != io.EOF {
			t.Fatalf("refused peer: got %v, want EOF", err)
		}
		c.Close()
	}
	select {
	case err := <-done:
		t.Fatalf("Accept returned after a refusal: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	l.Close()
	if err := <-done; !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after Close: %v", err)
	}
}

func TestClientUID(t *testing.T) {
	p := filepath.Join(t.TempDir(), "s.sock")
	hits := serveMode(t, p, os.Getuid(), 0o660)
	if err := get(ClientUID(p, time.Second, os.Getuid())); err != nil {
		t.Fatalf("the expected uid must be accepted: %v", err)
	}
	for _, want := range []int{os.Getuid() + 1, -1} {
		if err := get(ClientUID(p, time.Second, want)); !errors.Is(err, ErrWrongPeer) {
			t.Fatalf("expected uid %d: got %v, want ErrWrongPeer", want, err)
		}
	}
	if n := hits.Load(); n != 1 {
		t.Fatalf("handler reached %d times, want 1", n)
	}
}

func TestPeerIsNeverMatchesUnreadable(t *testing.T) {
	if peerIs(-1, -1) || peerIs(-1, 0) || peerIs(0, 1) {
		t.Fatal("must not match")
	}
	if !peerIs(0, 0) || !peerIs(1000, 1000) {
		t.Fatal("must match")
	}
}
