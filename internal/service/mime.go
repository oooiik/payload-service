package service

import (
	"fmt"
	"mime"
	"net/http"
	"strings"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
)

// SniffLen is how many leading bytes http.DetectContentType inspects. The
// upload streams on from there, so this is the only part of a file the API
// ever holds.
const SniffLen = 512

// genericMIME is what the sniffer answers when it recognises nothing. It is
// not a claim about the payload, only the absence of one, which is why a
// declared type is allowed to win over it.
const genericMIME = "application/octet-stream"

// MIMEResolver decides a payload's type from its magic bytes, checked against
// the configured whitelists.
//
// The rule (see docs/adr/0012) is: the bytes decide, the declared type is
// only cross-checked. The sniffer's vocabulary is narrower than the whitelist
// — application/msword, among others, comes back as application/octet-stream
// — so when the bytes say nothing, a whitelisted declared type is accepted;
// when they say something that contradicts the declaration, the request is
// rejected with 422 rather than silently reinterpreted.
type MIMEResolver struct {
	// byMIME maps every whitelisted content type onto the payload group it
	// belongs to.
	byMIME map[string]domain.PayloadType
}

// NewMIMEResolver builds a resolver over the configured whitelists.
func NewMIMEResolver(limits config.LimitsConfig) *MIMEResolver {
	byMIME := make(map[string]domain.PayloadType)
	for _, group := range []struct {
		types       []string
		payloadType domain.PayloadType
	}{
		{limits.AllowedMIMEDocument, domain.PayloadTypeDocument},
		{limits.AllowedMIMEImage, domain.PayloadTypeImage},
		{limits.AllowedMIMEVideo, domain.PayloadTypeVideo},
	} {
		for _, mimeType := range group.types {
			if normalised := normaliseMIME(mimeType); normalised != "" {
				byMIME[normalised] = group.payloadType
			}
		}
	}
	return &MIMEResolver{byMIME: byMIME}
}

// Resolution is what the resolver concluded about an uploaded file.
type Resolution struct {
	// PayloadType is the group the file belongs to.
	PayloadType domain.PayloadType
	// ContentType is what gets stored and sent to the processing service: the
	// sniffed type when the bytes were conclusive, the declared one otherwise.
	ContentType string
	// Detected is what the magic bytes alone said, kept for diagnostics.
	Detected string
}

// Resolve classifies a file from its declared content type and its leading
// bytes.
//
// It returns an error wrapping domain.ErrMediaTypeMismatch (422) when the
// declaration contradicts the bytes, and one wrapping
// domain.ErrUnsupportedMedia (415) when neither source names a whitelisted
// type.
func (r *MIMEResolver) Resolve(declared string, head []byte) (Resolution, error) {
	detected := normaliseMIME(http.DetectContentType(head))
	declared = normaliseMIME(declared)

	detectedType, detectedOK := r.byMIME[detected]
	declaredType, declaredOK := r.byMIME[declared]

	switch {
	// The bytes name a supported type.
	case detectedOK:
		switch {
		// Nothing was claimed, or nothing meaningful — trust the bytes.
		case declared == "" || declared == genericMIME:
			return Resolution{PayloadType: detectedType, ContentType: detected, Detected: detected}, nil
		// Claim and bytes agree on the group. They may still differ in the
		// exact type (a .png sent as image/jpeg); the bytes win, since that
		// is what the processing service will actually receive.
		case declaredOK && declaredType == detectedType:
			return Resolution{PayloadType: detectedType, ContentType: detected, Detected: detected}, nil
		default:
			return Resolution{}, fmt.Errorf(
				"service: declared %q but the payload is %q: %w",
				declared, detected, domain.ErrMediaTypeMismatch)
		}

	// The bytes are inconclusive: the declaration is all there is, and it is
	// accepted only if the whitelist already vouches for it.
	case detected == genericMIME:
		if declaredOK {
			return Resolution{PayloadType: declaredType, ContentType: declared, Detected: detected}, nil
		}
		return Resolution{}, fmt.Errorf(
			"service: content type %q is not supported: %w", displayMIME(declared), domain.ErrUnsupportedMedia)

	// The bytes name a type that is not on any whitelist. A declaration
	// claiming otherwise is a contradiction, not a reason to accept the file.
	case declaredOK:
		return Resolution{}, fmt.Errorf(
			"service: declared %q but the payload is %q: %w",
			declared, detected, domain.ErrMediaTypeMismatch)

	default:
		return Resolution{}, fmt.Errorf(
			"service: content type %q is not supported: %w", detected, domain.ErrUnsupportedMedia)
	}
}

// normaliseMIME strips parameters and case from a content type, so that
// "Text/Plain; charset=utf-8" and "text/plain" compare equal.
func normaliseMIME(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	if mediaType, _, err := mime.ParseMediaType(value); err == nil {
		return strings.ToLower(mediaType)
	}
	// An unparsable header is still reported back to the client, so keep the
	// part before any parameter rather than dropping the value entirely.
	base, _, _ := strings.Cut(value, ";")
	return strings.ToLower(strings.TrimSpace(base))
}

// displayMIME renders an absent content type readably in an error message.
func displayMIME(value string) string {
	if value == "" {
		return "<none>"
	}
	return value
}
