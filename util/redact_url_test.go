//  Copyright 2026-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package util

import "testing"

func TestURLWithoutUserInfo(t *testing.T) {
	cases := []struct{ in, out string }{
		{"http://u:dummypw@127.0.0.1:8091", "http://127.0.0.1:8091"},
		{"http://u:dummypw@127.0.0.1:8091/pools?x=1", "http://127.0.0.1:8091/pools?x=1"},
		{"https://u@host:18091", "https://host:18091"},
		{"http://:dummypw@host:8091", "http://host:8091"},
		{"couchbase://u:dummypw@h1,h2", "couchbase://h1,h2"},
		{"http://127.0.0.1:8091", "http://127.0.0.1:8091"},
		{"dir:/tmp/a@b", "dir:/tmp/a@b"},
		{"mock:", "mock:"},
		{"", ""},
		// does not parse (bad escape / bad port): still stripped
		{"http://u:dummy%zz@host:8091", "http://host:8091"},
		{"http://u:dummypw@host:bad port/x", "http://host:bad port/x"},
		// no scheme: parses as scheme "u", opaque "dummypw@host:8091"
		{"u:dummypw@host:8091", "host:8091"},
		{"u@host:8091", "host:8091"},
		// unescaped / ? # in the password: does not parse (invalid port)
		{"http://u:dummy/pw@host:8091", "http://host:8091"},
		{"http://u:dummy?pw@host:8091/pools", "http://host:8091/pools"},
		{"http://u:dummy#pw@host:8091", "http://host:8091"},
		// unescaped / or # after a numeric password start: parses as host u, port 12
		{"http://u:12/pw@host:8091", "http://host:8091"},
		{"http://u:123#pw@host:8091", "http://host:8091"},
		// network-path reference
		{"//u:dummypw@host:8091", "//host:8091"},
		// local store schemes carry no credentials
		{"file:data@2024", "file:data@2024"},
		{"mock:a@b", "mock:a@b"},
		// an '@' after "://" is taken for the end of userinfo: may take more than that, never leaks
		{"http://host:8091/a@b", "http://b"},
		{"http://host:bad port/a@b", "http://b"},
	}
	for _, c := range cases {
		if got := URLWithoutUserInfo(c.in); got != c.out {
			t.Errorf("URLWithoutUserInfo(%q) = %q, want %q", c.in, got, c.out)
		}
	}
}
