package objectstore

import "net/url"

// redactedPlaceholder replaces a URL that could not be parsed. A presigned
// URL is a bearer credential, so an unparsable one is dropped whole rather
// than logged in the hope that it is harmless.
const redactedPlaceholder = "<redacted>"

// signaturePrefixLen is how much of the signature survives redaction: enough
// to correlate two log lines about the same URL, far too little to replay it.
const signaturePrefixLen = 8

// sensitiveQueryParams are the presigning parameters that must never reach a
// log in full: the signature itself and the access key that produced it.
var sensitiveQueryParams = map[string]bool{
	"X-Amz-Signature":  true,
	"X-Amz-Credential": true,
	"Signature":        true,
	"AWSAccessKeyId":   true,
}

// RedactPresigned returns rawURL with its signature truncated and its
// credential removed, so a download URL can be logged without handing the
// reader of the log access to the object.
func RedactPresigned(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return redactedPlaceholder
	}

	query := u.Query()
	for name := range sensitiveQueryParams {
		value := query.Get(name)
		if value == "" {
			continue
		}
		if len(value) > signaturePrefixLen {
			value = value[:signaturePrefixLen]
		}
		query.Set(name, value+"...")
	}
	u.RawQuery = query.Encode()

	// The credentials of a userinfo-style URL are not part of the query and
	// would otherwise survive redaction untouched.
	if u.User != nil {
		u.User = url.User(u.User.Username())
	}
	return u.String()
}
