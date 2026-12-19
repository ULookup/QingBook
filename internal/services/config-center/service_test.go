package configcenter

import (
	"encoding/base64"
	"testing"

	p "qingbook/internal/platform"
)

func TestBootstrapCredentials(t *testing.T) {
	admin, reader := p.Random(32), p.Random(32)
	master := base64.StdEncoding.EncodeToString([]byte(p.Random(16)))
	for _, keys := range [][3]string{{"", admin, reader}, {master, "", reader}, {master, admin, ""}, {master, reader, reader}, {master, master, reader}, {master, admin, master}, {master, "short", reader}} {
		if _, err := New(nil, keys[0], keys[1], keys[2], false); err == nil {
			t.Error("incomplete or shared credentials accepted")
		}
	}
}
