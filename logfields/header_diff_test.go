package logfields

import (
	"bytes"
	"testing"
)

// The functions below are the otel-agent's originals, copied from
// internal/hostlogs/classify.go (release 0.3.0 and hostlogs-r4-rulebook 8a57e5f
// are byte-identical for them). They are the ORACLE: the kit's Strip and
// SplitProgram must agree with them on every input, which is what makes the
// agent's swap to the kit in P2 safe.

func oracleIndexByte(b []byte, c byte) int {
	for i, x := range b {
		if x == c {
			return i
		}
	}
	return -1
}

func oracleAfterTimestampAndHost(line []byte) []byte {
	var p int
	switch {
	case len(line) >= 16 && line[0] >= 'A' && line[0] <= 'Z' && line[3] == ' ' && line[15] == ' ':
		p = 16
	case len(line) > 0 && line[0] >= '0' && line[0] <= '9':
		p = oracleIndexByte(line, ' ') + 1
		if p == 0 {
			return line
		}
	default:
		return line
	}
	h := oracleIndexByte(line[p:], ' ')
	if h < 0 {
		return line
	}
	return line[p+h+1:]
}

func oracleSplitProgram(rest []byte) (prog, msg []byte) {
	for i, c := range rest {
		switch c {
		case ' ':
			return nil, rest
		case ':':
			if i == 0 {
				return nil, rest
			}
			return rest[:i], oracleTrim(rest[i+1:])
		case '[':
			if i == 0 {
				return nil, rest
			}
			end := oracleIndexByte(rest[i:], ']')
			if end < 0 || i+end+1 >= len(rest) || rest[i+end+1] != ':' {
				return nil, rest
			}
			return rest[:i], oracleTrim(rest[i+end+2:])
		}
	}
	return nil, rest
}

func oracleTrim(b []byte) []byte {
	for len(b) > 0 && b[0] == ' ' {
		b = b[1:]
	}
	return b
}

var splitEdgeCases = []string{
	"",
	" ",
	":",
	"x",
	"2026-12-19T07:00:36.519821-05:00 ubuntu k3s[561250]: body",
	"2026-12-19T07:00:36.519821-05:00 ubuntu kernel: audit: type=1400",
	"2026-12-19T07:00:36.519821-05:00 ubuntu prog: ",
	"2026-12-19T07:00:36.519821-05:00 ubuntu prog:no-space",
	"2026-12-19T07:00:36.519821-05:00 ubuntu prog:    many spaces",
	"2026-12-19T07:00:36.519821-05:00 ubuntu prog[1] missing colon",
	"2026-12-19T07:00:36.519821-05:00 ubuntu prog[1",
	"2026-12-19T07:00:36.519821-05:00 ubuntu prog[1]",
	"2026-12-19T07:00:36.519821-05:00 ubuntu prog[1]:",
	"2026-12-19T07:00:36.519821-05:00 ubuntu [1]: leading bracket",
	"2026-12-19T07:00:36.519821-05:00 ubuntu : leading colon",
	"2026-12-19T07:00:36.519821-05:00 ubuntu no program tag just text",
	"2026-12-19T07:00:36.519821-05:00",
	"2026-12-19T07:00:36.519821-05:00 ",
	"2026-12-19T07:00:36.519821-05:00 hostonly",
	"2026-12-19T07:00:36.519821-05:00 ubuntu p[a]b]: weird",
	"2026-12-19T07:00:36.519821-05:00 ubuntu p[a][b]: two",
	"Dec 19 07:00:36 ubuntu sshd[2210]: Accepted publickey",
	"Dec  3 07:00:36 ubuntu sshd[2210]: double-space day",
	"Dec 19 07:00:36 ubuntu",
	"Dec 19 07:00:36 ",
	"Dec 19 07:00:3",
	"Dec19 07:00:36 ubuntu sshd: bad bsd",
	"no timestamp k3s[1]: starts with prog",
	"{\"time\":\"x\"} json with no header",
	"9",
	"9 ",
	"9 h p: m",
	"\x00\xff garbage \x00: bytes",
}

func TestSplitMatchesAgentOracle(t *testing.T) {
	for _, c := range splitEdgeCases {
		line := []byte(c)
		wantRest := oracleAfterTimestampAndHost(line)
		wantProg, wantMsg := oracleSplitProgram(wantRest)
		gotRest, gotProg, gotMsg := Split(line)
		if !bytes.Equal(gotRest, wantRest) || !bytes.Equal(gotProg, wantProg) || !bytes.Equal(gotMsg, wantMsg) ||
			(gotProg == nil) != (wantProg == nil) {
			t.Errorf("Split(%q): got rest=%q prog=%q msg=%q, oracle rest=%q prog=%q msg=%q",
				c, gotRest, gotProg, gotMsg, wantRest, wantProg, wantMsg)
		}
	}
}

func TestSplitCorpusMatchesOracle(t *testing.T) {
	for _, f := range families {
		for _, line := range corpus(f, 30) {
			wantRest := oracleAfterTimestampAndHost(line)
			wantProg, wantMsg := oracleSplitProgram(wantRest)
			r, p, m := Split(line)
			if !bytes.Equal(r, wantRest) || !bytes.Equal(p, wantProg) || !bytes.Equal(m, wantMsg) {
				t.Fatalf("%s: split diverges from oracle on %q", f.prog, line)
			}
			if string(p) != f.prog {
				t.Fatalf("%s: program %q", f.prog, p)
			}
		}
	}
}

func FuzzSplitMatchesOracle(f *testing.F) {
	for _, c := range splitEdgeCases {
		f.Add([]byte(c))
	}
	f.Fuzz(func(t *testing.T, line []byte) {
		wantRest := oracleAfterTimestampAndHost(line)
		wantProg, wantMsg := oracleSplitProgram(wantRest)
		r, p, m := Split(line)
		if !bytes.Equal(r, wantRest) || !bytes.Equal(p, wantProg) || !bytes.Equal(m, wantMsg) {
			t.Fatalf("diverges on %q", line)
		}
	})
}
