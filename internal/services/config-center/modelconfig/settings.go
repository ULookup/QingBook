// Package modelconfig defines model settings shared by the publisher and its consumer.
package modelconfig

import (
	"net/netip"
	"net/url"
	"strconv"
	"strings"

	p "qingbook/internal/platform"
	configcenterpb "qingbook/internal/services/config-center/proto"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var Disabled = status.Error(codes.FailedPrecondition, "AI_DISABLED")

func Defaults() *configcenterpb.ModelSettings {
	c := &configcenterpb.ModelSettings{Provider: "openai-compatible", TimeoutMs: 25000, MaxOutputTokens: 1024,
		ContextBytes: 24576, RecentTurns: 12, HistoryHours: 24, MemoryLimit: 12, GroupMinutes: 30, GroupMessages: 20,
		ToolRounds: 3, RequestsPerMinute: 30, CompletionTimeoutMs: 3500}
	ApplyAgentDefaults(c)
	return c
}

// Older snapshots have no agent options. Fill only missing options so an
// operator's explicit false survives storage, gRPC and read/modify/write.
func ApplyAgentDefaults(c *configcenterpb.ModelSettings) {
	if c.RollingSummary == nil {
		c.RollingSummary = proto.Bool(true)
	}
	if c.HistorySearch == nil {
		c.HistorySearch = proto.Bool(true)
	}
	if c.HistoryCrossThread == nil {
		c.HistoryCrossThread = proto.Bool(true)
	}
	if c.HistoryPlanning == nil {
		c.HistoryPlanning = proto.Bool(true)
	}
}

// Check the actual dialed address as well as literals in the URL. Outbound
// model requests never use a proxy or follow redirects to another origin.
func AllowedIP(ip netip.Addr, loopback bool) bool {
	ip = ip.Unmap()
	if ip.IsLoopback() {
		return loopback
	}
	return ip.IsValid() && ip.IsGlobalUnicast() && !ip.IsPrivate() && ip.Zone() == "" &&
		!netip.MustParsePrefix("100.64.0.0/10").Contains(ip) &&
		!netip.MustParsePrefix("0.0.0.0/8").Contains(ip) &&
		!netip.MustParsePrefix("198.18.0.0/15").Contains(ip)
}

func validEndpoint(value string, loopback bool) bool {
	u, err := url.Parse(value)
	if err != nil || len(value) > 1024 || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery || u.Opaque != "" || u.Path == "" {
		return false
	}
	if u.Port() != "" {
		port, err := strconv.ParseUint(u.Port(), 10, 16)
		if err != nil || port == 0 {
			return false
		}
	}
	ip, _ := netip.ParseAddr(u.Hostname())
	if ip.IsValid() && !AllowedIP(ip, loopback) {
		return false
	}
	if strings.EqualFold(strings.TrimSuffix(u.Hostname(), "."), "localhost") {
		return false
	}
	return u.Scheme == "https" || loopback && ip.IsLoopback() && u.Scheme == "http"
}

func Validate(v *configcenterpb.ModelConfig, loopback bool) error {
	c := v.GetSettings()
	if c == nil || !c.Enabled || c.Provider != "openai-compatible" || !validEndpoint(c.Endpoint, loopback) ||
		!p.ValidText(c.Model, 128) || strings.ContainsAny(c.Model, "\r\n\t ") || !p.ValidText(v.ApiKey, 4096) || strings.ContainsAny(v.ApiKey, "\r\n\t ") ||
		c.TimeoutMs < 100 || c.TimeoutMs > 40000 || c.CompletionTimeoutMs < 100 || c.CompletionTimeoutMs > 10000 ||
		c.MaxOutputTokens < 16 || c.MaxOutputTokens > 8192 || c.ContextBytes < 4096 || c.ContextBytes > 131072 ||
		c.RecentTurns < 0 || c.RecentTurns > 50 || c.HistoryHours < 1 || c.HistoryHours > 720 ||
		c.MemoryLimit < 0 || c.MemoryLimit > 20 || c.GroupMinutes < 1 || c.GroupMinutes > 1440 ||
		c.GroupMessages < 1 || c.GroupMessages > 100 || c.ToolRounds < 0 || c.ToolRounds > 5 ||
		c.RequestsPerMinute < 1 || c.RequestsPerMinute > 600 {
		return p.Invalid
	}
	for _, ch := range v.ApiKey {
		if ch < 0x21 || ch > 0x7e {
			return p.Invalid
		}
	}
	return nil
}
