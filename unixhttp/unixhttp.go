// Package unixhttp serves and calls HTTP over a unix socket, owner-only by
// default, with SO_PEERCRED uid enforcement and stale-socket cleanup.
//
// Two processes under different users need ListenMode on the server (a
// group-accessible socket, the peer's access granted by the caller with an ACL
// or group on the socket or its directory) and ClientUID on the client. On the
// directory grant the peer search (x) only, never write: a peer that can write
// it can replace the socket.
package unixhttp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// ErrInUse is returned when another process is already listening on the path.
var ErrInUse = errors.New("unixhttp: socket is in use by a live listener")

// Listen creates the socket at path with mode 0600. A leftover socket file with
// no listener is removed; a live listener yields ErrInUse. Only connections from
// uid are accepted (others are closed before any byte is read).
func Listen(path string, uid int) (net.Listener, error) {
	return listen(path, uid, 0o600)
}

// ListenMode is Listen with the socket's permission bits chosen by the caller.
// uid is still the only peer accepted, whatever the mode lets connect. mode must
// keep owner read/write and may add group bits only (0600 to 0660): world bits
// and a negative uid are refused before the path is touched. The mode is applied
// with chmod, so on a path with a POSIX ACL the group bits become the ACL mask.
func ListenMode(path string, uid int, mode os.FileMode) (net.Listener, error) {
	if uid < 0 {
		return nil, fmt.Errorf("unixhttp: refusing to listen for invalid peer uid %d", uid)
	}
	if mode&^0o660 != 0 || mode&0o600 != 0o600 {
		return nil, fmt.Errorf("unixhttp: refusing socket mode %v (want 0600 to 0660)", mode)
	}
	return listen(path, uid, mode)
}

// umaskMu serialises the umask window in listen: the umask is process-wide, so
// two overlapping set/restore pairs could leave the wrong one in place.
var umaskMu sync.Mutex

func listen(path string, uid int, mode os.FileMode) (net.Listener, error) {
	if err := clearStale(path); err != nil {
		return nil, err
	}
	umaskMu.Lock()
	// Always owner-only here, whatever mode asks: the umask also applies to every
	// file other goroutines create and children they fork meanwhile. Only the
	// socket is widened, by the chmod below.
	old := unix.Umask(0o177)
	l, err := net.Listen("unix", path)
	unix.Umask(old)
	umaskMu.Unlock()
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, mode); err != nil {
		l.Close()
		return nil, err
	}
	return &peerListener{Listener: l, uid: uid}, nil
}

func clearStale(path string) error {
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("unixhttp: %s exists and is not a socket", path)
	}
	c, err := net.DialTimeout("unix", path, time.Second)
	if err == nil {
		c.Close()
		return ErrInUse
	}
	return os.Remove(path)
}

type peerListener struct {
	net.Listener
	uid int
}

func (p *peerListener) Accept() (net.Conn, error) {
	for {
		c, err := p.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if peerIs(peerUID(c), p.uid) {
			return c, nil
		}
		c.Close()
	}
}

func peerUID(c net.Conn) int {
	uc, ok := c.(*net.UnixConn)
	if !ok {
		return -1
	}
	raw, err := uc.SyscallConn()
	if err != nil {
		return -1
	}
	uid := -1
	if err := raw.Control(func(fd uintptr) {
		if cred, e := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED); e == nil {
			uid = int(cred.Uid)
		}
	}); err != nil {
		return -1
	}
	return uid
}

// peerIs reports whether the peer uid read from a connection is the wanted one.
// peerUID returns -1 when it cannot read the credentials; that never matches,
// even if -1 was (wrongly) configured as the wanted uid.
func peerIs(got, want int) bool { return got >= 0 && got == want }

// ErrWrongPeer is returned by a Client or ClientUID dial when the socket's server
// does not run as the required uid (test with errors.Is).
var ErrWrongPeer = errors.New("unixhttp: socket server uid differs from the caller's")

// Client returns an http.Client that dials the socket at path whatever the URL host is.
// Every dial verifies the server's SO_PEERCRED uid equals the caller's uid and refuses
// (closing the connection) otherwise, so a socket planted by another user is never trusted.
func Client(path string, timeout time.Duration) *http.Client {
	uid := os.Getuid()
	return client(path, timeout, uid, func(got int) error {
		return fmt.Errorf("%w (server uid %d, caller uid %d)", ErrWrongPeer, got, uid)
	})
}

// ClientUID is Client for a server that runs as another user: every dial requires
// the server's SO_PEERCRED uid to equal serverUID, and no other uid is accepted
// (not the caller's own). A negative serverUID refuses every dial.
func ClientUID(path string, timeout time.Duration, serverUID int) *http.Client {
	return client(path, timeout, serverUID, func(got int) error {
		return &uidError{got: got, want: serverUID}
	})
}

// uidError is ClientUID's refusal; the default error text would name the wrong rule.
type uidError struct{ got, want int }

func (e *uidError) Error() string {
	return fmt.Sprintf("unixhttp: socket server uid %d is not the expected uid %d", e.got, e.want)
}

func (e *uidError) Unwrap() error { return ErrWrongPeer }

func client(path string, timeout time.Duration, want int, refuse func(got int) error) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				c, err := d.DialContext(ctx, "unix", path)
				if err != nil {
					return nil, err
				}
				if got := peerUID(c); !peerIs(got, want) {
					c.Close()
					return nil, refuse(got)
				}
				return c, nil
			},
			MaxIdleConns:    2,
			IdleConnTimeout: 30 * time.Second,
		},
	}
}
