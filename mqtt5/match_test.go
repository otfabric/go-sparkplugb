// SPDX-License-Identifier: MIT

package mqtt5

import (
	"strings"
	"testing"
)

func TestMatch(t *testing.T) {
	cases := []struct {
		filter, name string
		want         bool
	}{
		{"a/b", "a/b", true},
		{"a/b", "a/c", false},
		{"a/b", "a", false},
		{"a", "a/b", false},
		{"a/+", "a/b", true},
		{"a/+", "a/", true},
		{"a/+", "a/b/c", false},
		{"+/+", "a/b", true},
		{"a/#", "a", true},
		{"a/#", "a/b/c", true},
		{"a/b/#", "a", false},
		{"#", "a/b", true},
		{"#", "$SYS/x", false},
		{"+/x", "$SYS/x", false},
		{"$SYS/#", "$SYS/x", true},
		{"spBv1.0/+/NCMD/n", "spBv1.0/g/NCMD/n", true},
		{"spBv1.0/STATE/+", "spBv1.0/STATE/h", true},
		{"$share/grp/spBv1.0/#", "spBv1.0/g/NDATA/n", true},
		{"$share/grp", "grp", false},
		{"/a", "/a", true},
		{"+/a", "/a", true},
	}
	for _, tc := range cases {
		if got := match(tc.filter, tc.name); got != tc.want {
			t.Errorf("match(%q, %q) = %v, want %v", tc.filter, tc.name, got, tc.want)
		}
	}
}

func FuzzMatch(f *testing.F) {
	f.Add("a/+/#", "a/b/c")
	f.Add("$share/g/#", "$SYS")
	f.Fuzz(func(t *testing.T, filter, name string) {
		// A filter without wildcards matches the topic it names.
		got := match(filter, name)
		if filter == name && !got && !containsWildcard(filter) && !strings.HasPrefix(filter, "$share/") {
			t.Errorf("match(%q, %q) = false", filter, name)
		}
	})
}

func containsWildcard(s string) bool {
	for _, c := range s {
		if c == '+' || c == '#' {
			return true
		}
	}
	return false
}
