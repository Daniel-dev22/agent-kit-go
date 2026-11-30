package storage

import "testing"

func TestIsPartNameMatchesOnlyGeneratedParts(t *testing.T) {
	const id = "0123456789abcdef01234567"
	for _, tc := range []struct {
		name string
		want bool
	}{
		{PartPath("a.txt", id), true},
		{PartPath("dir/a.txt", id)[len("dir/"):], true},
		{".x.part-y", false},
		{".notes.part-1", false},
		{"a.txt.part-" + id, false}, // no leading dot: not ours
		{"." + "a.part-" + id + "0", false},
		{"." + "a.part-" + "0123456789ABCDEF01234567", false},
		{".part-" + id, false}, // no target name
		{"", false},
	} {
		if got := IsPartName(tc.name); got != tc.want {
			t.Errorf("IsPartName(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}
