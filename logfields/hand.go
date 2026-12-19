package logfields

import "bytes"

// HandFunc is a hand-written parser for a fixed, security-relevant shape where
// a tokenizer is not expressive enough or the extra speed matters. Names lists
// every field it can emit; Compile checks a rule's declared fields against it.
// A HandFunc must not allocate and must keep every capture a slice of msg.
type HandFunc struct {
	Names []string
	Fn    func(msg []byte, out *Fields) Result
}

// builtinHand is the kit's registry. It is read-only after init.
var builtinHand = map[string]HandFunc{
	"sshd": {Names: []string{"event", "method", "user", "ip", "port", "sig"}, Fn: handSSHD},
	"sudo": {Names: []string{"user", "tty", "pwd", "target", "command"}, Fn: handSudo},
}

// Delimiters are package-level []byte so no call converts a string (a
// conversion over 32 bytes would allocate).
var (
	dFor       = []byte("for ")
	dInvalid   = []byte("invalid user ")
	dFrom      = []byte(" from ")
	dPort      = []byte(" port ")
	dSSH2      = []byte(" ssh2")
	dFromUser  = []byte("from user ")
	dColonSp   = []byte(": ")
	dSudoTTY   = []byte(" : TTY=")
	dSudoPWD   = []byte(" ; PWD=")
	dSudoUser  = []byte(" ; USER=")
	dSudoCmd   = []byte(" ; COMMAND=")
	dSpaceByte = byte(' ')
)

// cur is a tiny cursor with value semantics: no allocation, no escape.
type cur struct{ b []byte }

func (c *cur) lit(s []byte) bool {
	if bytes.HasPrefix(c.b, s) {
		c.b = c.b[len(s):]
		return true
	}
	return false
}

// until returns the non-empty text before s and advances past s.
func (c *cur) until(s []byte) ([]byte, bool) {
	j := bytes.Index(c.b, s)
	if j <= 0 {
		return nil, false
	}
	v := c.b[:j]
	c.b = c.b[j+len(s):]
	return v, true
}

func (c *cur) tok() ([]byte, bool) {
	j := bytes.IndexByte(c.b, dSpaceByte)
	if j <= 0 {
		return nil, false
	}
	v := c.b[:j]
	c.b = c.b[j+1:]
	return v, true
}

// handSSHD parses OpenSSH auth lines:
//
//	Accepted|Failed <method> for [invalid user ]<user> from <ip> port <port> ssh2[: <sig>]
//	Disconnected from user <user> <ip> port <port>
//
// Elastic's grok has no Disconnected pattern; this one adds it.
func handSSHD(line []byte, out *Fields) Result {
	if len(line) == 0 {
		return Miss
	}
	c := cur{line}
	switch line[0] {
	case 'A', 'F':
		event, ok1 := c.tok()
		method, ok2 := c.tok()
		if !ok1 || !ok2 || !c.lit(dFor) {
			return Miss
		}
		c.lit(dInvalid)
		user, ok3 := c.until(dFrom)
		ip, ok4 := c.until(dPort)
		port, ok5 := c.until(dSSH2)
		if !(ok3 && ok4 && ok5) {
			return Miss
		}
		var sig []byte
		if len(c.b) > 0 {
			if !c.lit(dColonSp) {
				return Miss
			}
			sig = c.b
		}
		out.add("event", event)
		out.add("method", method)
		out.add("user", user)
		out.add("ip", ip)
		out.add("port", port)
		if sig != nil {
			out.add("sig", sig)
		}
		return Hit
	case 'D':
		event, ok1 := c.tok()
		if !ok1 || !c.lit(dFromUser) {
			return Miss
		}
		user, ok2 := c.tok()
		ip, ok3 := c.until(dPort)
		if !ok2 || !ok3 || len(c.b) == 0 {
			return Miss
		}
		out.add("event", event)
		out.add("user", user)
		out.add("ip", ip)
		out.add("port", c.b)
		return Hit
	}
	return Miss
}

// handSudo parses "<user> : TTY=<t> ; PWD=<d> ; USER=<u> ; COMMAND=<cmd>".
func handSudo(line []byte, out *Fields) Result {
	c := cur{line}
	user, ok1 := c.until(dSudoTTY)
	tty, ok2 := c.until(dSudoPWD)
	pwd, ok3 := c.until(dSudoUser)
	target, ok4 := c.until(dSudoCmd)
	if !(ok1 && ok2 && ok3 && ok4) {
		return Miss
	}
	out.add("user", user)
	out.add("tty", tty)
	out.add("pwd", pwd)
	out.add("target", target)
	out.add("command", c.b)
	return Hit
}
