package logfields

import "bytes"

// Strip removes the leading timestamp and host from an rsyslog line, in either
// the traditional form ("Dec 13 10:00:01 host ") or the high-precision ISO form
// ("2026-12-13T10:00:01.123456+00:00 host "). A line that does not start with a
// recognisable timestamp, or has no host after it, is returned whole.
//
// Hoisted verbatim (behaviour, not text) from the otel-agent's FileClassifier;
// header_diff_test.go proves the two agree on a corpus of edge cases.
func Strip(line []byte) []byte {
	var p int
	switch {
	case len(line) >= 16 && line[0] >= 'A' && line[0] <= 'Z' && line[3] == ' ' && line[15] == ' ':
		p = 16 // "Dec 13 10:00:01 " and the double-space day "Dec  3 10:00:01 "
	case len(line) > 0 && line[0] >= '0' && line[0] <= '9':
		p = bytes.IndexByte(line, ' ') + 1 // ISO timestamp token
		if p == 0 {
			return line
		}
	default:
		return line
	}
	h := indexByteShort(line[p:], ' ')
	if h < 0 {
		return line
	}
	return line[p+h+1:]
}

// indexByteShort is a plain loop on purpose: the host token and the pid bracket
// are a few bytes away, and a bytes.IndexByte call costs more than the loop on
// short distances (Pi 4 median: BSD header split 78 ns with IndexByte, the
// agent's loop 59 ns). The long timestamp token still uses bytes.IndexByte.
func indexByteShort(b []byte, c byte) int {
	for i, x := range b {
		if x == c {
			return i
		}
	}
	return -1
}

// SplitProgram parses "prog[pid]: msg" and "prog: msg". With no program tag it
// returns a nil program and the whole input as the message. Both results are
// subslices of rest.
func SplitProgram(rest []byte) (prog, msg []byte) {
	for i, c := range rest {
		switch c {
		case ' ':
			return nil, rest
		case ':':
			if i == 0 {
				return nil, rest
			}
			return rest[:i], trimLeadSpace(rest[i+1:])
		case '[':
			if i == 0 {
				return nil, rest
			}
			end := indexByteShort(rest[i:], ']')
			if end < 0 || i+end+1 >= len(rest) || rest[i+end+1] != ':' {
				return nil, rest
			}
			return rest[:i], trimLeadSpace(rest[i+end+2:])
		}
	}
	return nil, rest
}

// Split is Strip followed by SplitProgram. rest is the line with timestamp and
// host removed (the agent's dedup key); prog and msg are subslices of it.
func Split(line []byte) (rest, prog, msg []byte) {
	rest = Strip(line)
	prog, msg = SplitProgram(rest)
	return rest, prog, msg
}

func trimLeadSpace(b []byte) []byte {
	for len(b) > 0 && b[0] == ' ' {
		b = b[1:]
	}
	return b
}
