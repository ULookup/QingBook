package platform

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"unicode/utf8"
)

// Management handlers are never registered on the public gateway. Each
// capability has a separate high-entropy credential and is off by default.
func EqualToken(token, want string) bool {
	return len(want) >= 32 && subtle.ConstantTimeCompare([]byte(token), []byte(want)) == 1
}

type AdminHandler func(*http.Request) (any, error)

func Admin(token string, handler AdminHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		if len(token) < 32 || !EqualToken(r.Header.Get("Authorization"), "Bearer "+token) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 32<<10)
		result, err := handler(r)
		if err != nil {
			code := Code(err)
			httpCode := http.StatusServiceUnavailable
			switch code {
			case "INVALID_ARGUMENT":
				httpCode = http.StatusBadRequest
			case "VERSION_CONFLICT":
				httpCode = http.StatusConflict
			case "NOT_FOUND":
				httpCode = http.StatusNotFound
			case "FORBIDDEN":
				httpCode = http.StatusForbidden
			}
			w.WriteHeader(httpCode)
			result = map[string]string{"code": code}
		}
		_ = json.NewEncoder(w).Encode(result)
	}
}

// Management objects and tool arguments use lowercase, unambiguous keys.
// Validate each object separately, including the nested model settings.
func DecodeJSON(src io.Reader, dst any) error {
	raw, err := io.ReadAll(io.LimitReader(src, (32<<10)+1))
	if err != nil || len(raw) > 32<<10 || !utf8.Valid(raw) {
		return Invalid
	}
	fields := json.NewDecoder(bytes.NewReader(raw))
	if t, err := fields.Token(); err != nil || t != json.Delim('{') {
		return Invalid
	}
	seen := map[string]bool{}
	for fields.More() {
		t, err := fields.Token()
		name, ok := t.(string)
		if err != nil || !ok || seen[name] || name != strings.ToLower(name) {
			return Invalid
		}
		seen[name] = true
		var value json.RawMessage
		if fields.Decode(&value) != nil || bytes.Equal(value, []byte("null")) {
			return Invalid
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(dst) != nil || decoder.Decode(new(any)) != io.EOF {
		return Invalid
	}
	return nil
}
