package app

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestLocalRedisBootstrap(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("local launch script requires bash")
	}
	// Keep both Compose and the Go service out of the test. Only advertise
	// mock programs to the launch script, including during error paths.
	bin := t.TempDir()
	for name, script := range map[string]string{
		"dirname": `echo ../../scripts`,
		"docker": `
case "$*" in
  "compose -f compose.local.yaml -p qingbook-local up -d --wait") ;;
  *" port local-auth-redis 6379") echo "$AUTH_ADDR" ;;
  *" port local-redis 6379") echo 127.0.0.1:62322 ;;
  *) echo unexpected-compose; exit 1 ;;
esac`,
		"go": `echo "started $QS_AUTH_REDIS_URL $QS_REDIS_URL"`,
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+script+"\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name string
		env  []string
		want string
	}{
		{"separate ports", []string{"AUTH_ADDR=127.0.0.1:62321"}, "started redis://:local-auth-redis-only@127.0.0.1:62321 redis://127.0.0.1:62322"},
		{"external", []string{"QS_AUTH_REDIS_URL=redis://external"}, "started redis://external"},
		{"empty port", nil, "Missing or unexpected loopback address"},
		{"public port", []string{"AUTH_ADDR=0.0.0.0:6379"}, "Missing or unexpected loopback address"},
		{"bad port", []string{"AUTH_ADDR=127.0.0.1:99999"}, "Missing or unexpected loopback address"},
		{"base", []string{"QS_LOCAL_PROJECT=qingbook"}, "Use a separate"},
		{"async", []string{"QS_LOCAL_PROJECT=qingbook-async"}, "Use a separate"},
		{"custom async", []string{"QS_LOCAL_PROJECT=other", "QS_ASYNC_PROJECT=other"}, "Use a separate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(bash, "../../scripts/local.sh")
			cmd.Env = append([]string{"PATH=" + bin, "QS_CACHE_KEY=test"}, tc.env...)
			out, err := cmd.CombinedOutput()
			if (err == nil) != strings.HasPrefix(tc.want, "started") || !strings.HasPrefix(string(out), tc.want) {
				t.Fatalf("launch returned %q, %v", out, err)
			}
		})
	}
}
