//  Copyright 2026-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package util

import (
	"net/url"
	"strings"
)

// schemes of query's datastore, configstore and accounting store URIs that name no
// server, so carry no credentials
var _LOCAL_STORE_SCHEMES = map[string]bool{"file": true, "dir": true, "mock": true,
	"stub": true, "gometrics": true}

// URLWithoutUserInfo returns s with any "user:password@" removed from its authority,
// so that a server URL that carries credentials can be logged. Strings that are not
// URLs, or have no userinfo, are returned unchanged.
func URLWithoutUserInfo(s string) string {
	start := 0 // where the authority starts
	if i := strings.Index(s, "://"); i >= 0 {
		start = i + 3
	} else if strings.HasPrefix(s, "//") {
		start = 2
	}

	u, err := url.Parse(s)
	if err == nil && u.User != nil {
		u.User = nil
		return u.String()
	}

	// url.Parse found no userinfo, which it also does for a password with an unescaped
	// / ? or # (http://u:12/pw@host parses as host u, port 12, path /pw@host; with a non
	// numeric port it fails) and for no scheme (user:pass@host parses as scheme user,
	// opaque pass@host). Take everything up to the last '@' after the scheme for userinfo.
	// This may take more than the userinfo (an '@' in a path), but never leaves a
	// password in.
	at := strings.LastIndexByte(s[start:], '@')
	if at < 0 {
		return s
	}
	if err == nil && start == 0 &&
		(!strings.Contains(u.Opaque, "@") || _LOCAL_STORE_SCHEMES[u.Scheme]) {
		// no authority (dir:/path/with@sign), or a local store (file:data@2024),
		// not user:pass@host
		return s
	}
	return s[:start] + s[start+at+1:]
}
