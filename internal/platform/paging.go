package platform

import (
	"encoding/base64"
	"strconv"
	"strings"
)

// Keyset cursors are positions only. Every page still applies the caller's
// current visibility and domain filters. IDs may contain colons.
func Cursor(at int64, id string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(at, 10) + ":" + id))
}

func ParseCursor(cursor string) (int64, string, error) {
	if cursor == "" {
		return 0, "", nil
	}
	if len(cursor) > 160 {
		return 0, "", Invalid
	}
	data, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return 0, "", Invalid
	}
	t, id, ok := strings.Cut(string(data), ":")
	at, err := strconv.ParseInt(t, 10, 64)
	if !ok || err != nil || at < 1 || !ValidID(id) {
		return 0, "", Invalid
	}
	return at, id, nil
}
