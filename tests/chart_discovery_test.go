package tests

import (
	"bytes"
	"errors"
	"io"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestChartDiscoveryCredentials(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm not installed")
	}
	for _, mode := range []struct {
		name, settings string
		enabled, reads bool
	}{
		{"default", "", true, true},
		{"disabled", "search.enabled=false", false, false},
		{"index-only", "search.reads=false", true, false},
		{"explicit", "search.enabled=true,search.reads=true", true, true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			args := []string{"template", "qingbook", "../deploy/chart"}
			if mode.settings != "" {
				args = append(args, "--set", mode.settings)
			}
			data, err := exec.Command("helm", args...).Output()
			if err != nil {
				t.Fatal(err)
			}
			roles := map[string]bool{}
			owners := map[string][]string{}
			callers := map[string][]string{}
			stream := yaml.NewDecoder(bytes.NewReader(data))
			for {
				var doc struct {
					Kind     string
					Metadata struct{ Name string }
					Spec     struct {
						Rules []struct {
							From []struct{ Source struct{ Principals []string } }
							To   []struct{ Operation struct{ Paths []string } }
						}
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
				if doc.Kind == "AuthorizationPolicy" && strings.HasSuffix(doc.Metadata.Name, "-callers") {
					for _, rule := range doc.Spec.Rules {
						for _, from := range rule.From {
							for _, principal := range from.Source.Principals {
								_, owner, ok := strings.Cut(principal, "/sa/")
								if !ok {
									t.Fatal("missing caller service account")
								}
								for _, to := range rule.To {
									for _, path := range to.Operation.Paths {
										callers[path] = append(callers[path], owner)
									}
								}
							}
						}
					}
				}
				if doc.Kind != "Deployment" {
					continue
				}
				name := doc.Metadata.Name
				roles[name] = true
				for _, v := range doc.Spec.Template.Spec.Containers[0].Env {
					owners[v.Name] = append(owners[v.Name], name)
					ref := v.ValueFrom.Ref
					switch v.Name {
					case "QS_SEARCH_ENABLED":
						check(t, v.Value, strconv.FormatBool(mode.reads))
					case "QS_ES_URL", "QS_ES_USERNAME", "QS_ES_PASSWORD":
						if ref.Name != "qingbook-"+name || ref.Key != v.Name {
							t.Fatal("shared ES credentials", name)
						}
					case "QS_INDEX_TOKEN":
						if ref.Name != "qingbook-index-reader" || ref.Key != v.Name {
							t.Fatal("unexpected index credential")
						}
					}
				}
			}
			for _, roles := range owners {
				slices.Sort(roles)
			}
			check(t, roles["recommendation"], true)
			check(t, owners["QS_RECOMMENDATION_TOPIC"], []string{"recommendation", "relay-space"})
			check(t, roles["search"], mode.enabled)
			check(t, roles["search-indexer"], mode.enabled)
			for _, path := range []string{"/qingshu.space.Space/ReadPostIndex", "/qingshu.space.Space/ConfirmPostIndex", "/qingshu.message_store.MessageStore/ReadMessageIndex"} {
				if mode.enabled {
					check(t, callers[path], []string{"search-indexer"})
				} else {
					check(t, len(callers[path]), 0)
				}
			}
			check(t, slices.Contains(callers["/qingshu.message_store.MessageStore/GetHeads"], "message"), mode.reads)
			if mode.enabled {
				check(t, owners["QS_INDEX_TOKEN"], []string{"message-store", "search-indexer", "space"})
				check(t, owners["QS_ES_PASSWORD"], []string{"search", "search-indexer"})
			} else {
				check(t, len(owners["QS_INDEX_TOKEN"])+len(owners["QS_ES_PASSWORD"]), 0)
				if bytes.Contains(data, []byte("sa/search-indexer")) {
					t.Fatal("disabled search has access to source RPCs")
				}
			}
			check(t, owners["QS_SEARCH_ENABLED"], []string{"message", "space"})
		})
	}
	for _, args := range []string{"kafka.recommendationTopic=qs.events.v1", "asyncWrites.enabled=true,kafka.recommendationTopic=qs.message-writes.v1"} {
		if err := exec.Command("helm", "template", "qingbook", "../deploy/chart", "--set", args).Run(); err == nil {
			t.Fatal("chart accepted colliding topics")
		}
	}
}
