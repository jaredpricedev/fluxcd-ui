package store

import "testing"

func TestChartVersionsFromOCIRepositories(t *testing.T) {
	for _, tt := range []struct {
		chartVersion, tag string
		same              bool
	}{
		{"6.7.1", "6.7.1", true},
		{"6.7.1+4d5bd3562f0b", "6.7.1", true}, // helm-controller appended the digest
		{"1.2.3+build.7", "1.2.3_build.7", true},
		{"6.7.1+4d5bd3562f0b", "6.6.3", false},
		{"1.2.3+build.7", "1.2.3", false},
		{"", "6.7.1", false},
	} {
		if got := sameVersion(tt.chartVersion, tt.tag); got != tt.same {
			t.Errorf("sameVersion(%q, %q) = %v", tt.chartVersion, tt.tag, got)
		}
	}
	for in, want := range map[string]string{
		"6.7.1+4d5bd3562f0b": "6.7.1",
		"1.2.3+build.7":      "1.2.3_build.7",
		"1.2.3+ABCDEF012345": "1.2.3_ABCDEF012345",
		"2.0.0":              "2.0.0",
	} {
		if got := OCIChartTag(in); got != want {
			t.Errorf("OCIChartTag(%q) = %q, want %q", in, got, want)
		}
	}
}
