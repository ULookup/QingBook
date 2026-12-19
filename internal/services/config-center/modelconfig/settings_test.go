package modelconfig

import (
	"net/netip"
	"strings"
	"testing"

	p "qingbook/internal/platform"
	configcenterpb "qingbook/internal/services/config-center/proto"
)

func TestModelDestinationAndKey(t *testing.T) {
	for _, addr := range []string{"0.0.0.0", "127.0.0.1", "10.0.1.2", "192.168.8.1", "172.21.0.2", "100.64.2.9", "169.254.169.254", "198.18.0.1", "224.0.0.12", "::1", "::ffff:127.0.0.1", "fd00::1", "fe80::1"} {
		if AllowedIP(netip.MustParseAddr(addr), false) {
			t.Errorf("allowed local or reserved address %s", addr)
		}
	}
	c := Defaults()
	c.Enabled = true
	c.Model = "external-chat"
	v := &configcenterpb.ModelConfig{Settings: c, ApiKey: p.Random(32)}
	for _, u := range []string{"", "http://example.invalid/chat", "https://example.invalid", "https://localhost./chat", "https://user:secret@example.invalid/chat", "https://example.invalid/chat?key=secret", "https://example.invalid/chat#token", "https://example.invalid:0/chat", "https://example.invalid:80000/chat", "https://127.0.0.1/chat", "https://[::1]/chat", "https://[::ffff:169.254.169.254]/chat"} {
		c.Endpoint = u
		if Validate(v, false) == nil {
			t.Errorf("unexpected model endpoint %q", u)
		}
	}
	c.Endpoint = "https://model.example.invalid/v1/chat/completions"
	if err := Validate(v, false); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"", "a b", "\tbad", "value\nheader", "prefix\x01suffix", strings.Repeat("a", 4097)} {
		v.ApiKey = k
		if Validate(v, false) == nil {
			t.Error("accepted invalid credential")
		}
	}
}
