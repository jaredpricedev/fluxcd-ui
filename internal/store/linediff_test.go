package store

import (
	"slices"
	"strings"
	"testing"
)

func TestUnifiedLineDiffHunks(t *testing.T) {
	lines := func(n ...string) string { return strings.Join(n, "\n") + "\n" }
	for _, tc := range []struct {
		name string
		a, b string
		ctx  int
		want []DiffLine
	}{
		{name: "identical", a: lines("a", "b"), b: lines("a", "b"), ctx: 3, want: nil},
		{
			name: "changed line with context",
			a:    lines("a", "b", "c"), b: lines("a", "B", "c"), ctx: 1,
			want: []DiffLine{{"ctx", "a"}, {"del", "b"}, {"add", "B"}, {"ctx", "c"}},
		},
		{
			name: "distant changes are split into hunks",
			a:    lines("1", "2", "3", "4", "5", "6", "7", "8", "9", "10"),
			b:    lines("1", "x", "3", "4", "5", "6", "7", "8", "y", "10"),
			ctx:  1,
			want: []DiffLine{
				{"ctx", "1"}, {"del", "2"}, {"add", "x"}, {"ctx", "3"},
				{"hunk", "···"},
				{"ctx", "8"}, {"del", "9"}, {"add", "y"}, {"ctx", "10"},
			},
		},
		{
			name: "insertion keeps common lines",
			a:    lines("a", "c"), b: lines("a", "b", "c"), ctx: 3,
			want: []DiffLine{{"ctx", "a"}, {"add", "b"}, {"ctx", "c"}},
		},
		{name: "from nothing", a: "", b: lines("a", "b"), ctx: 3, want: []DiffLine{{"add", "a"}, {"add", "b"}}},
		{name: "to nothing", a: lines("a"), b: "", ctx: 3, want: []DiffLine{{"del", "a"}}},
	} {
		if got := UnifiedLineDiff(tc.a, tc.b, tc.ctx); !slices.Equal(got, tc.want) {
			t.Errorf("%s: UnifiedLineDiff = %v, want %v", tc.name, got, tc.want)
		}
	}
}
