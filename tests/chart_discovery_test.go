package tests

import (
	"bytes"
	"errors"
	"io"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestChartDiscoveryCredentials(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm not installed")
	}
	for _, mode := range []string{"search.enabled=false", "search.enabled=true,search.reads=false", "search.enabled=true,search.reads=true"} {
		t.Run(mode, func(t *testing.T) {
			data, err := exec.Command("helm", "template", "qingbook", "../deploy/chart", "--set", mode).Output()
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
			enabled := strings.Contains(mode, "search.enabled=true")
			check(t, roles["search"], enabled)
			check(t, roles["search-indexer"], enabled)
			for _, path := range []string{"/qingshu.space.Space/ReadPostIndex", "/qingshu.space.Space/ConfirmPostIndex", "/qingshu.message_store.MessageStore/ReadMessageIndex"} {
				if enabled {
					check(t, callers[path], []string{"search-indexer"})
				} else {
					check(t, len(callers[path]), 0)
				}
			}
			reads := strings.Contains(mode, "search.reads=true")
			check(t, slices.Contains(callers["/qingshu.message_store.MessageStore/GetHeads"], "message"), reads)
			if enabled {
				check(t, owners["QS_INDEX_TOKEN"], []string{"message-store", "search-indexer", "space"})
				check(t, owners["QS_ES_PASSWORD"], []string{"search", "search-indexer"})
			} else {
				check(t, len(owners["QS_INDEX_TOKEN"])+len(owners["QS_ES_PASSWORD"]), 0)
				if bytes.Contains(data, []byte("sa/search-indexer")) {
					t.Fatal("disabled search has access to source RPCs")
				}
			}
			if reads {
				check(t, owners["QS_SEARCH_ENABLED"], []string{"message", "space"})
			} else {
				check(t, len(owners["QS_SEARCH_ENABLED"]), 0)
			}
		})
	}
	for _, args := range []string{"kafka.recommendationTopic=qs.events.v1", "asyncWrites.enabled=true,kafka.recommendationTopic=qs.message-writes.v1"} {
		if err := exec.Command("helm", "template", "qingbook", "../deploy/chart", "--set", args).Run(); err == nil {
			t.Fatal("chart accepted colliding topics")
		}
	}
}
