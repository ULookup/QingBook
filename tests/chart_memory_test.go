package tests

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestChartMemoryCredentials(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm not installed")
	}
	const configured = "memory.enabled=true,memory.qdrantURL=https://index:6333,memory.encoderURL=https://encoder:8443"
	render := func(mode string) ([]byte, error) {
		return exec.Command("helm", "template", "qingbook", "../deploy/chart", "--set", mode).Output()
	}
	for _, mode := range []string{"memory.enabled=false", configured} {
		data, err := render(mode)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte("/sa/memory-worker")) {
			t.Fatal("worker received RPC access")
		}
		stream := yaml.NewDecoder(bytes.NewReader(data))
		owners := map[string]map[string]string{}
		for {
			var doc struct {
				Kind     string
				Metadata struct{ Name string }
				Spec     struct {
					Template struct {
						Spec struct{ Containers []chartContainer }
					}
				}
			}
			if err := stream.Decode(&doc); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatal(err)
			}
			name := doc.Metadata.Name
			if doc.Kind == "Service" && name == "memory-worker" {
				t.Fatal("background worker exposed a service")
			}
			if doc.Kind != "Deployment" {
				continue
			}
			container := doc.Spec.Template.Spec.Containers[0]
			if name == "memory-worker" {
				check(t, len(container.EnvFrom), 0)
			}
			for _, v := range container.Env {
				if name == "memory-worker" && (strings.HasPrefix(v.Name, "QS_CONFIG_") || strings.HasPrefix(v.Name, "QS_KAFKA_") || v.Name == "QS_NATS_URL") {
					t.Fatalf("unrelated credential or connection %s", v.Name)
				}
				if !strings.HasPrefix(v.Name, "QS_MEMORY_") {
					continue
				}
				if owners[name] == nil {
					owners[name] = map[string]string{}
				}
				if strings.HasSuffix(v.Name, "_KEY") {
					check(t, v.Value, "")
					check(t, v.ValueFrom.Ref.Key, v.Name)
					owners[name][v.Name] = v.ValueFrom.Ref.Name
				} else {
					owners[name][v.Name] = v.Value
				}
			}
		}
		if mode != configured {
			check(t, len(owners), 0)
			continue
		}
		check(t, len(owners), 2)
		for service, role := range map[string]string{"assistant": "reader", "memory-worker": "writer"} {
			check(t, owners[service], map[string]string{
				"QS_MEMORY_QDRANT_URL": "https://index:6333", "QS_MEMORY_ENCODER_URL": "https://encoder:8443",
				"QS_MEMORY_QDRANT_KEY": "qingbook-memory-" + role, "QS_MEMORY_ENCODER_KEY": "qingbook-memory-encoder",
			})
		}
	}
	for _, invalid := range []string{"memory.enabled=true", "env.QS_MEMORY_ENCODER_KEY=global",
		configured + ",memory.writerSecret=qingbook-memory-reader", configured + ",memory.encoderURL=https://encoder:8443/embed"} {
		if _, err := render(invalid); err == nil {
			t.Fatalf("unsafe private service configuration accepted %s", invalid)
		}
	}
}

func TestChartMemoryCompose(t *testing.T) {
	data, err := os.ReadFile("../compose.memory.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var overlay struct {
		Networks map[string]struct{ Internal bool }
		Services map[string]struct {
			Environment map[string]string
			Networks    []string
			Ports       []any
			Volumes     []any
		}
	}
	if err := yaml.Unmarshal(data, &overlay); err != nil {
		t.Fatal(err)
	}
	check(t, overlay.Networks["memory"].Internal, true)
	check(t, len(overlay.Services), 4)
	for _, name := range []string{"memory-index", "memory-encoder"} {
		role := overlay.Services[name]
		check(t, role.Networks, []string{"memory"})
		check(t, len(role.Ports), 0)
		check(t, len(role.Volumes), 1)
	}
	encoder := overlay.Services["memory-encoder"].Environment["API_KEY"]
	index := overlay.Services["memory-index"].Environment
	reader, writer := index["QDRANT__SERVICE__READ_ONLY_API_KEY"], index["QDRANT__SERVICE__API_KEY"]
	if reader == writer || reader == encoder || writer == encoder {
		t.Fatal("shared private service credential")
	}
	for service, key := range map[string]string{"assistant": reader, "memory-worker": writer} {
		client := overlay.Services[service]
		check(t, client.Networks, []string{"default", "memory"})
		check(t, client.Environment["QS_MEMORY_QDRANT_KEY"], key)
		check(t, client.Environment["QS_MEMORY_ENCODER_KEY"], encoder)
		for _, value := range []string{key, encoder} {
			if !strings.HasPrefix(value, "${QS_MEMORY_") || !strings.Contains(value, ":?") {
				t.Fatal("private service credential must be externally supplied")
			}
		}
	}
}
