package service_test

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/service"
)

// testLimits mirrors the documented whitelists of SYSTEM_DESIGN.md 13.
func testLimits() config.LimitsConfig {
	return config.LimitsConfig{
		MaxUploadBytes:      1 << 20,
		MaxTextBytes:        1 << 10,
		AllowedMIMEDocument: []string{"application/pdf", "application/msword", "text/plain"},
		AllowedMIMEImage:    []string{"image/jpeg", "image/png", "image/webp", "image/gif"},
		AllowedMIMEVideo:    []string{"video/mp4", "video/quicktime", "video/webm"},
		ListDefaultLimit:    20,
		ListMaxLimit:        100,
	}
}

// Byte prefixes real enough for http.DetectContentType to recognise them.
var (
	pngMagic  = []byte("\x89PNG\r\n\x1a\n")
	gifMagic  = []byte("GIF89a")
	pdfMagic  = []byte("%PDF-1.7\n")
	zipMagic  = []byte("PK\x03\x04")
	mp4Magic  = append([]byte{0x00, 0x00, 0x00, 0x18}, []byte("ftypmp42")...)
	docMagic  = []byte{0xD0, 0xCF, 0x11, 0xE0, 0xA1, 0xB1, 0x1A, 0xE1} // OLE2, what .doc really is
	textBytes = []byte("just some text\n")
)

func TestResolveClassifiesByMagicBytes(t *testing.T) {
	resolver := service.NewMIMEResolver(testLimits())

	cases := map[string]struct {
		declared    string
		head        []byte
		wantType    domain.PayloadType
		wantContent string
	}{
		"png without a declaration": {
			declared: "", head: pngMagic,
			wantType: domain.PayloadTypeImage, wantContent: "image/png",
		},
		"png declared generically": {
			declared: "application/octet-stream", head: pngMagic,
			wantType: domain.PayloadTypeImage, wantContent: "image/png",
		},
		"gif declared with a charset parameter": {
			declared: "image/gif; charset=binary", head: gifMagic,
			wantType: domain.PayloadTypeImage, wantContent: "image/gif",
		},
		"pdf": {
			declared: "application/pdf", head: pdfMagic,
			wantType: domain.PayloadTypeDocument, wantContent: "application/pdf",
		},
		"mp4": {
			declared: "video/mp4", head: mp4Magic,
			wantType: domain.PayloadTypeVideo, wantContent: "video/mp4",
		},
		"plain text is a document, not a text payload": {
			declared: "text/plain", head: textBytes,
			wantType: domain.PayloadTypeDocument, wantContent: "text/plain",
		},
		// The sniffer does not know .doc, so the declaration is what is left
		// to go on — accepted because the whitelist vouches for it.
		"msword falls back to the declared type": {
			declared: "application/msword", head: docMagic,
			wantType: domain.PayloadTypeDocument, wantContent: "application/msword",
		},
		// Within one group the bytes win over the claim: the processing
		// service receives what was actually stored.
		"jpeg claim over png bytes keeps the sniffed type": {
			declared: "image/jpeg", head: pngMagic,
			wantType: domain.PayloadTypeImage, wantContent: "image/png",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			resolution, err := resolver.Resolve(tc.declared, tc.head)

			require.NoError(t, err)
			assert.Equal(t, tc.wantType, resolution.PayloadType)
			assert.Equal(t, tc.wantContent, resolution.ContentType)
		})
	}
}

func TestResolveRejectsContradictionsWith422(t *testing.T) {
	resolver := service.NewMIMEResolver(testLimits())

	cases := map[string]struct {
		declared string
		head     []byte
	}{
		"image claimed, pdf delivered": {declared: "image/png", head: pdfMagic},
		"pdf claimed, image delivered": {declared: "application/pdf", head: gifMagic},
		"pdf claimed, zip delivered":   {declared: "application/pdf", head: zipMagic},
		"unlisted type claimed over recognisable bytes": {
			declared: "application/x-custom", head: pngMagic,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := resolver.Resolve(tc.declared, tc.head)

			require.Error(t, err)
			assert.ErrorIs(t, err, domain.ErrMediaTypeMismatch)
			// The mismatch is a refinement of the unsupported-media kind, so
			// both hold — that is what keeps the 415 branch from catching it
			// first.
			assert.ErrorIs(t, err, domain.ErrUnsupportedMedia)
		})
	}
}

func TestResolveRejectsUnsupportedWith415(t *testing.T) {
	resolver := service.NewMIMEResolver(testLimits())

	cases := map[string]struct {
		declared string
		head     []byte
	}{
		"unknown bytes, nothing declared":     {declared: "", head: docMagic},
		"unknown bytes, unlisted declaration": {declared: "application/x-custom", head: docMagic},
		"recognised but unlisted type":        {declared: "", head: zipMagic},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := resolver.Resolve(tc.declared, tc.head)

			require.Error(t, err)
			assert.ErrorIs(t, err, domain.ErrUnsupportedMedia)
			assert.NotErrorIs(t, err, domain.ErrMediaTypeMismatch)
		})
	}
}

func TestResolveIgnoresAConfiguredTypeThatIsNotWhitelisted(t *testing.T) {
	// A deployment that drops video from the whitelist must reject video,
	// even though the sniffer recognises it perfectly well.
	limits := testLimits()
	limits.AllowedMIMEVideo = []string{"video/webm"}
	resolver := service.NewMIMEResolver(limits)

	_, err := resolver.Resolve("video/mp4", mp4Magic)

	require.Error(t, err)
	assert.ErrorIs(t, err, domain.ErrUnsupportedMedia)
}

func TestResolveWorksOnAShortHead(t *testing.T) {
	resolver := service.NewMIMEResolver(testLimits())

	// Fewer bytes than the sniffer's window: still enough for a GIF.
	resolution, err := resolver.Resolve("", bytes.Clone(gifMagic))

	require.NoError(t, err)
	assert.Equal(t, domain.PayloadTypeImage, resolution.PayloadType)
}
