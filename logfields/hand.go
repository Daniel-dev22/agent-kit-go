package logfields

import "bytes"

// HandFunc is a hand-written parser for a fixed, security-relevant shape where
// a tokenizer is not expressive enough or the extra speed matters. Names lists
// every field it can emit; a rule using it must declare ALL of them (Compile
// enforces this, so the catalogue is exactly what can be emitted). A HandFunc
// must not allocate and must keep every capture a slice of msg.
type HandFunc struct {
	Names []string
	Fn    func(msg []byte, out *Fields) Result
}

// builtinHand is the kit's registry. It is read-only after init and cannot be
// shadowed through Options.
var builtinHand = map[string]HandFunc{
	"sshd": {Names: []string{"event", "method", "user", "ip", "port", "sig"}, Fn: handSSHD},
	"sudo": {Names: []string{"user", "reason", "tty", "pwd", "target", "command"}, Fn: handSudo},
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
	dSudoSep   = []byte(" : ")
	dSudoTTY   = []byte("TTY=")
	dSudoTTYm  = []byte(" ; TTY=")
	dSudoPWD   = []byte(" ; PWD=")
	dSudoUser  = []byte(" ; USER=")
	dSudoCmd   = []byte("COMMAND=")
	dSemi      = []byte(" ; ")
	dEq        = []byte{'='}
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

// validPort reports 1 to 5 ASCII digits.
func validPort(b []byte) bool {
	if len(b) == 0 || len(b) > 5 {
		return false
	}
	for _, c := range b {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// validIP is a cheap shape check (not a full parse, which would allocate): an
// IPv4 dotted quad or an IPv6 literal, optionally with a %zone. It exists so a
// forged tail is rejected rather than captured under an "ip" field.
func validIP(b []byte) bool {
	if len(b) < 2 || len(b) > 64 {
		return false
	}
	addr, zone := b, []byte(nil)
	if z := bytes.IndexByte(b, '%'); z >= 0 {
		addr, zone = b[:z], b[z+1:]
		if len(addr) < 2 || len(zone) == 0 {
			return false
		}
		// sshd logs a link-local peer with its scope name (getnameinfo
		// NI_NUMERICHOST), e.g. fe80::1%eth0: the zone is an interface name.
		for _, c := range zone {
			// Linux dev_valid_name rejects only '/', ':', whitespace and NUL, so
			// names like lan+ or eth#1 are legal: refuse only space, '%' and control
			// bytes (a narrower set would reject a real tail and make an injected
			// one unique).
			if c <= ' ' || c == 0x7f || c == '%' {
				return false
			}
		}
	}
	sep := false
	for _, c := range addr {
		switch {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'f', c >= 'A' && c <= 'F':
		case c == '.' || c == ':':
			sep = true
		default:
			return false
		}
	}
	return sep
}

// sshdAuthTail finds the server-written tail of "<user> from <ip> port <port>
// ssh2[: <sig>]". Text on BOTH sides of the tail is client-controlled (the user
// name before it, and for a certificate key the signature's key id after it), so
// neither first-match nor last-match is sound. Every " from <ip> port <port>
// ssh2" candidate that ends the line or is followed by ": " is enumerated; the
// line is a hit only when exactly one validates, otherwise it is ambiguous and a
// Miss (the raw message is kept). allowEmpty admits an empty user after
// "invalid user " (scanners send one). Allocation free: a candidate costs one
// IndexByte-style scan, and the common line has exactly one " from ".
//
// allowSig is true only for the methods whose server tail can carry ": <info>"
// (publickey, hostbased, gssapi-with-mic, gssapi-keyex). For every other method
// (password, keyboard-interactive, none) sshd ends the line at "ssh2", so a candidate followed by more text
// is client text and is skipped: the tail is then unique by construction, and a
// client cannot force a Miss by embedding a fake tail in its user name.
func sshdAuthTail(b []byte, allowEmpty, allowSig bool) (user, ip, port, sig []byte, ok bool) {
	for off := 0; ; {
		i := bytes.Index(b[off:], dFrom)
		if i < 0 {
			return user, ip, port, sig, ok
		}
		f := off + i
		off = f + 1
		if f == 0 && !allowEmpty {
			continue
		}
		rest := b[f+len(dFrom):]
		j := bytes.IndexByte(rest, dSpaceByte)
		if j <= 0 || !validIP(rest[:j]) {
			continue
		}
		cip := rest[:j]
		rest = rest[j:]
		if !bytes.HasPrefix(rest, dPort) {
			continue
		}
		rest = rest[len(dPort):]
		j = bytes.IndexByte(rest, dSpaceByte)
		if j <= 0 || !validPort(rest[:j]) {
			continue
		}
		cport := rest[:j]
		rest = rest[j:]
		if !bytes.HasPrefix(rest, dSSH2) {
			continue
		}
		rest = rest[len(dSSH2):]
		var csig []byte
		if len(rest) > 0 {
			if !allowSig || !bytes.HasPrefix(rest, dColonSp) || len(rest) == len(dColonSp) {
				continue
			}
			csig = rest[len(dColonSp):]
		}
		if ok {
			return nil, nil, nil, nil, false // two valid tails: ambiguous
		}
		user, ip, port, sig, ok = b[:f], cip, cport, csig, true
	}
}

// handSSHD parses OpenSSH auth lines:
//
//	Accepted|Failed <method> for [invalid user ]<user> from <ip> port <port> ssh2[: <sig>]
//	Disconnected from user <user> <ip> port <port>
//
// The user name is chosen by the client before authentication and may contain
// spaces, " from ", " port " and " ssh2", so a left-to-right scan lets an
// attacker forge ip and port (the classic fail2ban log-injection shape). Text
// after the tail is client-chosen too (a certificate key id), so see
// sshdAuthTail: exactly one shape-valid tail is a Hit, zero or several are a
// Miss (the raw message is kept, no field is invented). port and ip values are checked
// for SHAPE only; a consumer that needs an integer or address must still parse.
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
		invalid := c.lit(dInvalid)
		// The methods whose server tail carries ": <info>": the key (publickey,
		// hostbased) and the GSSAPI display name (auth2_record_info in auth2-gss.c).
		allowSig := string(method) == "publickey" || string(method) == "hostbased" ||
			string(method) == "gssapi-with-mic" || string(method) == "gssapi-keyex"
		user, ip, port, sig, ok := sshdAuthTail(c.b, invalid, allowSig)
		if !ok {
			return Miss
		}
		out.add("event", event)
		out.add("method", method)
		if len(user) > 0 {
			out.add("user", user)
		}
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
		p := bytes.LastIndex(c.b, dPort)
		if p <= 0 {
			return Miss
		}
		port := c.b[p+len(dPort):]
		head := c.b[:p]
		sp := bytes.LastIndexByte(head, dSpaceByte)
		if sp <= 0 {
			return Miss
		}
		ip := head[sp+1:]
		if !validPort(port) || !validIP(ip) {
			return Miss
		}
		out.add("event", event)
		out.add("user", head[:sp])
		out.add("ip", ip)
		out.add("port", port)
		return Hit
	}
	return Miss
}

// handSudo parses sudo's command log:
//
//	<user> : [<reason> ; ]TTY=<t> ; PWD=<d> ; USER=<u> ; [GROUP=.. ; TSID=.. ; ENV=.. ; ]COMMAND=<cmd>
//
// The reason prefix is what sudo writes for refusals ("3 incorrect password
// attempts", "user NOT in sudoers"), the security-relevant events; it is
// emitted as "reason". target is one token: the optional GROUP/TSID/ENV
// segments are skipped, never folded into it.
//
// Inherent ambiguity: PWD and COMMAND are user-controlled text. A working
// directory literally named "x ; USER=nobody ; COMMAND=y" is indistinguishable
// from the real separators because sudo does not escape them, and this parser
// reads left to right, so such a directory would forge target and command. The
// COMMAND text itself can never forge an earlier field. Treat pwd and command
// as untrusted text, and take authority decisions from the auth.log source
// rather than from a field captured here.
func handSudo(line []byte, out *Fields) Result {
	c := cur{line}
	user, ok := c.until(dSudoSep)
	if !ok {
		return Miss
	}
	var reason []byte
	if !c.lit(dSudoTTY) {
		if reason, ok = c.until(dSudoTTYm); !ok {
			return Miss
		}
	}
	tty, ok := c.until(dSudoPWD)
	if !ok {
		return Miss
	}
	pwd, ok := c.until(dSudoUser)
	if !ok {
		return Miss
	}
	target, ok := c.until(dSemi)
	if !ok || bytes.IndexByte(target, dSpaceByte) >= 0 {
		return Miss
	}
	for !c.lit(dSudoCmd) { // skip GROUP=, TSID=, ENV=, CHROOT= segments
		j := bytes.Index(c.b, dSemi)
		if j <= 0 || !bytes.Contains(c.b[:j], dEq) {
			return Miss
		}
		c.b = c.b[j+len(dSemi):]
	}
	out.add("user", user)
	if reason != nil {
		out.add("reason", reason)
	}
	out.add("tty", tty)
	out.add("pwd", pwd)
	out.add("target", target)
	out.add("command", c.b)
	return Hit
}
