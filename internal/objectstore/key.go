package objectstore

import (
	"mime"
	"path"
	"slices"
	"time"

	"github.com/google/uuid"
)

// KeyPrefix is the top-level folder every payload object is stored under.
const KeyPrefix = "payloads"

// dateLayout lays the keys out by upload day, which keeps bucket listings
// browsable and makes lifecycle rules per period straightforward.
const dateLayout = "2006/01/02"

// extensionByMIME pins the extension of every content type on the configured
// whitelists. The standard mime database resolves some of them to less usual
// spellings (image/jpeg to .jfif, for instance) and its answers depend on the
// system's mime.types file, so the mapping the service relies on is explicit.
var extensionByMIME = map[string]string{
	"text/plain":               ".txt",
	"application/pdf":          ".pdf",
	"application/msword":       ".doc",
	"image/jpeg":               ".jpg",
	"image/png":                ".png",
	"image/webp":               ".webp",
	"image/gif":                ".gif",
	"video/mp4":                ".mp4",
	"video/quicktime":          ".mov",
	"video/webm":               ".webm",
	"application/octet-stream": "",
}

// NewObjectKey builds the storage key of a payload uploaded at now with the
// given content type, in the form payloads/YYYY/MM/DD/{uuid}{ext}.
//
// The key is derived entirely server-side. There is deliberately no filename
// parameter: the name the client sent is stored in a separate column and can
// never take part in the path, which rules out traversal and collisions.
func NewObjectKey(now time.Time, contentType string) string {
	name := uuid.NewString() + extensionFor(contentType)
	return path.Join(KeyPrefix, now.UTC().Format(dateLayout), name)
}

// extensionFor resolves the file extension of a content type, including the
// leading dot. Unknown types get no extension rather than a guessed one.
func extensionFor(contentType string) string {
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return ""
	}
	if ext, ok := extensionByMIME[mediaType]; ok {
		return ext
	}

	// Fall back to the system database, sorted so that a type with several
	// registered extensions always yields the same key shape.
	candidates, err := mime.ExtensionsByType(mediaType)
	if err != nil || len(candidates) == 0 {
		return ""
	}
	slices.Sort(candidates)
	return candidates[0]
}
