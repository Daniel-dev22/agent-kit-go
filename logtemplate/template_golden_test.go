package logtemplate

import (
	"flag"
	"os"
	"strconv"
	"strings"
	"testing"
)

var update = flag.Bool("update", false, "rewrite golden column 3")

const goldenPath = "testdata/template_golden.tsv"

// goldenRow is one data line of template_golden.tsv. idx is the 0-based line
// index so update mode can rewrite exactly that line.
type goldenRow struct {
	idx      int
	class    string
	rawIn    string
	input    string
	expected string
}

func parseGolden(t *testing.T, data []byte) []goldenRow {
	t.Helper()
	var rows []goldenRow
	for i, line := range strings.Split(string(data), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 3 {
			t.Fatalf("line %d: want 3 tab-separated columns, got %d", i+1, len(f))
		}
		switch f[0] {
		case "ops", "app", "pair":
		default:
			t.Fatalf("line %d: unknown class %q", i+1, f[0])
		}
		in, err := strconv.Unquote(f[1])
		if err != nil {
			t.Fatalf("line %d: input: %v", i+1, err)
		}
		exp, err := strconv.Unquote(f[2])
		if err != nil {
			t.Fatalf("line %d: expected: %v", i+1, err)
		}
		rows = append(rows, goldenRow{idx: i, class: f[0], rawIn: f[1], input: in, expected: exp})
	}
	return rows
}

// rewriteGolden regenerates column 3 of every data row from the Go function,
// the spec, and returns the new file contents.
func rewriteGolden(t *testing.T, data []byte) []byte {
	t.Helper()
	lines := strings.Split(string(data), "\n")
	for _, r := range parseGolden(t, data) {
		lines[r.idx] = r.class + "\t" + r.rawIn + "\t" + strconv.Quote(string(AppendTemplate(nil, r.input)))
	}
	return []byte(strings.Join(lines, "\n"))
}

func checkGoldenCoverage(t *testing.T, rows []goldenRow) {
	t.Helper()
	var ops, app, levelOps, errOps int
	var pairs []goldenRow
	for _, r := range rows {
		switch r.class {
		case "ops":
			ops++
			if strings.Contains(r.input, `{"level"`) {
				levelOps++
			}
			if strings.Contains(r.input, "err=") || strings.Contains(r.input, "error=") || strings.Contains(r.input, "msg=") {
				errOps++
			}
		case "app":
			app++
		case "pair":
			pairs = append(pairs, r)
		}
	}
	if ops < 30 {
		t.Errorf("ops rows: got %d, want >= 30", ops)
	}
	if app < 30 {
		t.Errorf("app rows: got %d, want >= 30", app)
	}
	if len(pairs)%2 != 0 || len(pairs) < 20 {
		t.Fatalf("pair rows: got %d, want an even count >= 20 (10 pairs)", len(pairs))
	}
	for i := 0; i < len(pairs); i += 2 {
		a, b := pairs[i], pairs[i+1]
		if a.expected == b.expected {
			t.Errorf("pair at line %d/%d normalises to the same template %q", a.idx+1, b.idx+1, a.expected)
		}
	}
	if levelOps < 12 {
		t.Errorf(`ops rows containing {"level": got %d, want >= 12`, levelOps)
	}
	if errOps < 8 {
		t.Errorf("ops rows containing err=, error= or msg=: got %d, want >= 8", errOps)
	}
}

func TestTemplateGolden(t *testing.T) {
	data, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if *update {
		if err := os.WriteFile(goldenPath, rewriteGolden(t, data), 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
		if data, err = os.ReadFile(goldenPath); err != nil {
			t.Fatalf("re-read golden: %v", err)
		}
	}
	rows := parseGolden(t, data)
	checkGoldenCoverage(t, rows)
	for _, r := range rows {
		if got := string(AppendTemplate(nil, r.input)); got != r.expected {
			t.Errorf("line %d (%s) input %q: got %q, want %q", r.idx+1, r.class, r.input, got, r.expected)
		}
	}
}
