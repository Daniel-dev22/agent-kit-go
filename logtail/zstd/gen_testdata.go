//go:build ignore

// gen_testdata regenerates testdata/*.zst and testdata/manifest.txt with the
// zstd CLI from deterministic synthetic inputs (no real log content).
//
//	go run gen_testdata.go    (from this directory; needs /usr/bin/zstd)
package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
)

func syslogText(n int, seed uint64) []byte {
	r := rand.New(rand.NewPCG(seed, 0x5eed))
	hosts := []string{"node-a", "node-b", "edge-01", "edge-02", "db-primary"}
	progs := []string{"sshd", "cron", "kernel", "systemd", "dockerd", "nginx", "chronyd"}
	msgs := []string{
		"Accepted publickey for svc from 10.%d.%d.%d port %d ssh2",
		"Started session %d of user svc.",
		"eth0: link up, speed %d Mbps",
		"request completed status=%d bytes=%d latency_ms=%d",
		"connection from 192.168.%d.%d closed after %d s",
		"job %d finished rc=0 elapsed=%dms",
		"time sync: offset %d us, frequency %d ppm",
	}
	var b bytes.Buffer
	sec := 0
	for b.Len() < n {
		sec += r.IntN(3)
		h, p := hosts[r.IntN(len(hosts))], progs[r.IntN(len(progs))]
		m := msgs[r.IntN(len(msgs))]
		args := make([]any, strings.Count(m, "%d"))
		for i := range args {
			args[i] = r.IntN(65535)
		}
		fmt.Fprintf(&b, "Jan 01 %02d:%02d:%02d %s %s[%d]: ", sec/3600%24, sec/60%60, sec%60, h, p, 100+r.IntN(30000))
		fmt.Fprintf(&b, m, args...)
		b.WriteByte('\n')
	}
	return b.Bytes()[:n]
}

func main() {
	random := make([]byte, 1<<20)
	r := rand.New(rand.NewPCG(7, 11))
	for i := range random {
		random[i] = byte(r.Uint32())
	}
	inputs := map[string][]byte{
		"empty":      {},
		"onebyte":    []byte("x"),
		"repeat100k": bytes.Repeat([]byte("the quick brown fox jumps over the lazy dog\n"), 100<<10/44+1)[:100<<10],
		"random1m":   random,
		"syslog8k":   syslogText(8<<10, 3),
		"syslog200k": syslogText(200<<10, 1),
		"multiblock": syslogText(700<<10, 2),
	}
	type job struct {
		name  string
		input string
		args  []string
		pipe  bool
	}
	var jobs []job
	for name := range inputs {
		for _, lvl := range []string{"1", "3", "9", "19"} {
			if name == "random1m" && lvl != "1" {
				continue // incompressible: raw blocks at every level; keep the repo small
			}
			jobs = append(jobs, job{name: fmt.Sprintf("%s.l%s", name, lvl), input: name, args: []string{"-" + lvl}})
		}
	}
	jobs = append(jobs,
		job{name: "syslog200k.l3.nocheck", input: "syslog200k", args: []string{"-3", "--no-check"}},
		job{name: "syslog200k.l3.nofcs", input: "syslog200k", args: []string{"-3"}, pipe: true},
		job{name: "multiblock.l1.nofcs", input: "multiblock", args: []string{"-1"}, pipe: true},
	)

	tmp, err := os.MkdirTemp("", "zstdgen")
	check(err)
	defer os.RemoveAll(tmp)
	check(os.MkdirAll("testdata", 0o755))

	var manifest []string
	for _, j := range jobs {
		data := inputs[j.input]
		args := append([]string{"-q", "-c"}, j.args...)
		cmd := exec.Command("/usr/bin/zstd", args...)
		if j.pipe {
			cmd.Stdin = bytes.NewReader(data)
		} else {
			p := filepath.Join(tmp, j.input)
			check(os.WriteFile(p, data, 0o644))
			cmd.Args = append(cmd.Args, p)
		}
		var out bytes.Buffer
		cmd.Stdout = &out
		cmd.Stderr = os.Stderr
		check(cmd.Run())
		file := j.name + ".zst"
		check(os.WriteFile(filepath.Join("testdata", file), out.Bytes(), 0o644))
		manifest = append(manifest, fmt.Sprintf("%x %d %s", sha256.Sum256(data), len(data), file))
	}
	sort.Strings(manifest)
	check(os.WriteFile(filepath.Join("testdata", "manifest.txt"), []byte(strings.Join(manifest, "\n")+"\n"), 0o644))
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}
