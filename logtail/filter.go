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
}

// Classifier inspects one line. It runs once per line on the hot path and must
// not allocate or retain line.
type Classifier func(source string, line []byte) Info

type verdict uint8

const (
	keep verdict = iota
	dropProgram
	dropSeverity
)

// filter holds the pre-queue policy. Dropped lines still advance the cursor:
// the cursor tracks what was consumed, not what was queued.
type filter struct {
	classify  Classifier
	min       Severity
	drop      map[string]struct{}
	collapse  bool
	rate      float64 // lines per second, 0 = unlimited
	burst     float64
	exemptSec bool
	tokens    float64
	last      time.Time
	hasLast   bool
}

func newFilter(cfg Config) *filter {
	f := &filter{
		classify:  cfg.Classify,
		min:       cfg.MinSeverity,
		drop:      make(map[string]struct{}, len(cfg.DropPrograms)),
		collapse:  cfg.CollapseRepeats,
		rate:      cfg.RatePerSec,
		burst:     float64(cfg.RateBurst),
		exemptSec: cfg.RateExemptSecurity,
	}
	for _, p := range cfg.DropPrograms {
		f.drop[p] = struct{}{}
	}
	f.tokens = f.burst
	return f
}

// refill advances the per-node token bucket. Called once per Poll.
func (f *filter) refill(now time.Time) {
	if f.rate <= 0 {
		return
	}
	if f.hasLast {
		f.tokens += now.Sub(f.last).Seconds() * f.rate
		if f.tokens > f.burst {
			f.tokens = f.burst
		}
	}
	f.last, f.hasLast = now, true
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
	if !src.Security && info.Severity != SevUnknown && info.Severity < f.min {
		return info, dropSeverity
	}
	if info.Key == nil {
		info.Key = line
	}
	return info, keep
}

// takeToken spends one token of the per-node rate cap. Over-cap lines are
// dropped and counted, never queued: the cap bounds ingest under a flood.
func (f *filter) takeToken(security bool) bool {
	if f.rate <= 0 || (security && f.exemptSec) {
		return true
	}
	if f.tokens < 1 {
		return false
	}
	f.tokens--
	return true
}
