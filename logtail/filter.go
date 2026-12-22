package logtail

import "time"

// Severity orders log lines. SevUnknown is a line whose severity could not be
// determined; it always passes the floor (unknown is not low).
type Severity uint8

const (
	SevUnknown Severity = iota
	SevDebug
	SevInfo
	SevNotice
	SevWarning
	SevErr
	SevCrit
	SevAlert
	SevEmerg
)

// Info is what a Classifier learns about one line. The package owns only the
// mechanism: host log files written by rsyslog carry no severity, so the policy
// (what is an error, which program a line belongs to) is the caller's.
type Info struct {
	Severity Severity
	// Program is matched against Config.DropPrograms.
	Program string
	// Key is what repeat-collapse compares. Raw lines never repeat byte for
	// byte because of their timestamp, so a classifier returns the line with
	// its timestamp stripped. Empty means "compare the whole line".
	Key []byte
	// BypassFloor keeps a line that is below the severity floor (a classifier's
	// "this is control-plane trouble whatever its level"). It never bypasses the
	// program drop list or the rate cap, and a line that was not below the floor is
	// not counted as bypassed.
	BypassFloor bool
}

// Classifier inspects one line. It runs once per line on the hot path and must
// not allocate or retain line.
type Classifier func(source string, line []byte) Info

type verdict uint8

const (
	keep verdict = iota
	dropProgram
	dropSeverity
	keepBypass // below the floor, kept by Info.BypassFloor: counted, then handled as keep
)

// Drop reasons, the keys of Stats.DroppedByReason.
const (
	ReasonProgram      = "program"
	ReasonSeverity     = "severity"
	ReasonRate         = "rate"
	ReasonRateSecurity = "rate_security"
)

// bucket is a token bucket refilled by elapsed time, so the admitted rate is
// rate lines per second whatever the poll interval is.
type bucket struct {
	rate, burst, tokens float64
	last                time.Time
	has                 bool
}

func newBucket(rate float64, burst int) bucket {
	return bucket{rate: rate, burst: float64(burst), tokens: float64(burst)}
}

func (b *bucket) refill(now time.Time) {
	if b.rate <= 0 {
		return
	}
	if b.has {
		if d := now.Sub(b.last).Seconds(); d > 0 { // a clock step back adds nothing
			b.tokens += d * b.rate
			if b.tokens > b.burst {
				b.tokens = b.burst
			}
		}
	}
	b.last, b.has = now, true
}

func (b *bucket) take() bool {
	if b.rate <= 0 {
		return true
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// filter holds the pre-queue policy. Dropped lines still advance the cursor:
// the cursor tracks what was consumed, not what was queued.
type filter struct {
	classify Classifier
	min      Severity
	drop     map[string]struct{}
	collapse bool
	normal   bucket // node-wide cap for non-security sources
	security bucket // separate, higher cap for Security sources
}

func newFilter(cfg Config) *filter {
	f := &filter{
		classify: cfg.Classify,
		min:      cfg.MinSeverity,
		drop:     make(map[string]struct{}, len(cfg.DropPrograms)),
		collapse: cfg.CollapseRepeats,
		normal:   newBucket(cfg.RatePerSec, cfg.RateBurst),
		security: newBucket(cfg.RateSecurityPerSec, cfg.RateSecurityBurst),
	}
	for _, p := range cfg.DropPrograms {
		f.drop[p] = struct{}{}
	}
	return f
}

// refill advances both buckets. Called once per Poll.
func (f *filter) refill(now time.Time) {
	f.normal.refill(now)
	f.security.refill(now)
}

// admit classifies a line and applies the program drop list and the severity
// floor. A security source bypasses the floor, never the drop list.
func (f *filter) admit(src SourceConfig, line []byte) (Info, verdict) {
	var info Info
	if f.classify != nil {
		info = f.classify(src.Name, line)
	}
	if _, drop := f.drop[info.Program]; drop && info.Program != "" {
		return info, dropProgram
	}
	if !src.Security && info.Severity != SevUnknown {
		floor := f.min
		if src.MinSeverity != SevUnknown {
			floor = src.MinSeverity
		}
		if info.Severity < floor {
			if !info.BypassFloor {
				return info, dropSeverity
			}
			if info.Key == nil {
				info.Key = line
			}
			return info, keepBypass
		}
	}
	if info.Key == nil {
		info.Key = line
	}
	return info, keep
}

// takeToken spends one token of the matching cap. Security lines draw only on
// the security bucket, so a flood in one class cannot starve the other. An
// over-cap line is dropped by the caller, which counts it.
func (f *filter) takeToken(security bool) bool {
	if security {
		return f.security.take()
	}
	return f.normal.take()
}
