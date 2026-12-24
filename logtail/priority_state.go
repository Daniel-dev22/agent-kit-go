package logtail

import (
	"slices"
	"strconv"
	"strings"
	"time"
)

// debounceEntry is one held key. Times are unix nanoseconds.
type debounceEntry struct {
	Ep    int64  `json:"ep"`              // episode start
	Last  int64  `json:"last"`            // last shipped line or standing marker
	Seen  int64  `json:"seen"`            // last hit
	Win   int64  `json:"win,omitempty"`   // start of the open window, 0 when none
	Held  uint64 `json:"held,omitempty"`  // hits held in the open window
	Since uint64 `json:"since,omitempty"` // hits held since the last standing marker
	Tpl   string `json:"tpl"`
}

// debounceSrc is one rule's keys, "<source>|<template hash hex>" -> entry.
type debounceSrc map[string]debounceEntry

// debDelta is one key's change, carried by a Batch like its cursor commits and
// applied at Ack, so cursor and windows reach disk in one atomic write.
type debDelta struct {
	k    dkey
	rule string
	key  string
	e    debounceEntry
	del  bool
}

func (p *prio) persistKey(k dkey) string {
	return p.srcNames[k.src] + "|" + strconv.FormatUint(k.tpl, 16)
}

// delta lists every key changed since the last durable write. The set stays
// until commitLocked succeeds, so a failed write is retried by the next Poll.
func (p *prio) delta() []debDelta {
	if len(p.dirty) == 0 {
		return nil
	}
	out := make([]debDelta, 0, len(p.dirty))
	for k := range p.dirty {
		d := debDelta{k: k, rule: p.rules[k.rule].Name, key: p.persistKey(k)}
		if e, ok := p.win[k]; ok {
			d.e = *e
		} else {
			d.del = true
		}
		out = append(out, d)
	}
	slices.SortFunc(out, func(a, b debDelta) int { return strings.Compare(a.rule+a.key, b.rule+b.key) })
	return out
}

// clean forgets the keys a successful write made durable.
func (p *prio) clean(deb []debDelta) {
	for _, d := range deb {
		delete(p.dirty, d.k)
	}
}

// applyDebounce returns base with the deltas applied. Only the rules touched
// are copied; the committed map is never mutated, so a failed write leaves it
// as it was.
func applyDebounce(base map[string]debounceSrc, deb []debDelta) map[string]debounceSrc {
	if len(deb) == 0 {
		return base
	}
	out := make(map[string]debounceSrc, len(base)+1)
	for k, v := range base {
		out[k] = v
	}
	copied := map[string]struct{}{}
	for _, d := range deb {
		if _, ok := copied[d.rule]; !ok {
			m := make(debounceSrc, len(out[d.rule])+1)
			for k, v := range out[d.rule] {
				m[k] = v
			}
			out[d.rule], copied[d.rule] = m, struct{}{}
		}
		if d.del {
			delete(out[d.rule], d.key)
		} else {
			out[d.rule][d.key] = d.e
		}
	}
	for r, m := range out {
		if len(m) == 0 {
			delete(out, r)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// load rebuilds the live windows from the saved state and returns the state it
// kept. Entries of a rule or source that no longer exists, entries idle past
// twice the rule's Reemit, and keys beyond the per-source cap are dropped;
// timestamps in the future (a clock that stepped back) are clamped to now.
func (p *prio) load(saved map[string]debounceSrc, now time.Time) map[string]debounceSrc {
	n := now.UnixNano()
	srcIdx := make(map[string]int, len(p.srcNames))
	for i, s := range p.srcNames {
		srcIdx[s] = i
	}
	ruleIdx := make(map[string]int, len(p.rules))
	for i := range p.rules {
		ruleIdx[p.rules[i].Name] = i
	}
	var keep map[string]debounceSrc
	for rname, m := range saved {
		ri, ok := ruleIdx[rname]
		if !ok || p.rules[ri].Action == PriorityKeep {
			continue
		}
		for key, e := range m {
			cut := strings.LastIndexByte(key, '|')
			if cut < 0 {
				continue
			}
			si, ok := srcIdx[key[:cut]]
			tpl, err := strconv.ParseUint(key[cut+1:], 16, 64)
			if !ok || err != nil || p.perSrc[si] >= maxDebounceKeys {
				continue
			}
			e.Ep, e.Last, e.Seen = min(e.Ep, n), min(e.Last, n), min(e.Seen, n)
			if e.Win > n {
				e.Win = n
			}
			if n-e.Seen > 2*int64(p.rules[ri].Reemit) {
				continue
			}
			ent := e
			p.win[dkey{src: si, rule: ri, tpl: tpl}] = &ent
			p.perSrc[si]++
			if keep == nil {
				keep = map[string]debounceSrc{}
			}
			if keep[rname] == nil {
				keep[rname] = debounceSrc{}
			}
			keep[rname][key] = e
		}
	}
	return keep
}
