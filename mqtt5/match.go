// SPDX-License-Identifier: MIT

package mqtt5

import "strings"

// match reports whether the topic name matches the topic filter, as MQTT 5.0
// 4.7 defines it: "+" matches one level, a final "#" the parent level and
// any number below it, and a wildcard in the first level does not match a
// topic that starts with "$". A shared subscription ($share/<name>/<filter>)
// matches as its filter.
func match(filter, name string) bool {
	if rest, ok := strings.CutPrefix(filter, "$share/"); ok {
		_, f, ok := strings.Cut(rest, "/")
		if !ok {
			return false
		}
		filter = f
	}
	if strings.HasPrefix(name, "$") && (strings.HasPrefix(filter, "+") || strings.HasPrefix(filter, "#")) {
		return false
	}
	for {
		fl, frest, fmore := strings.Cut(filter, "/")
		if fl == "#" && !fmore {
			return true
		}
		nl, nrest, nmore := strings.Cut(name, "/")
		if fl != "+" && fl != nl {
			return false
		}
		switch {
		case !fmore && !nmore:
			return true
		case !nmore:
			// "a/#" matches "a": the filter's remainder is only "#".
			return frest == "#"
		case !fmore:
			return false
		}
		filter, name = frest, nrest
	}
}
