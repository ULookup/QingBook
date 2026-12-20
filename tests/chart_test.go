package tests

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
	"google.golang.org/protobuf/proto"

	"qingbook/internal/rpc"
	commonpb "qingbook/internal/rpc/proto"
)

func TestChartPublicMethods(t *testing.T) {
	data, err := os.ReadFile("../deploy/chart/values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values struct {
		Callers map[string]map[string][]string
	}
	if err = yaml.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{}
	for target, callers := range values.Callers {
		for _, name := range callers["gateway"] {
			allowed[target+"/"+name] = true
		}
	}
	for target, service := range rpc.Services() {
		for j := 0; j < service.Methods().Len(); j++ {
			method := service.Methods().Get(j)
			name := string(service.Name()) + "/" + string(method.Name())
			public := proto.GetExtension(method.Options(), commonpb.E_Access).(commonpb.Access) != commonpb.Access_INTERNAL
			// ValidateSession is invoked by the gateway itself before dispatch.
			// It must remain internal even though the mesh grants it to this caller.
			needsRPC := public
			if name == "Auth/ValidateSession" || name == "Auth/BatchValidateSessions" {
				if public {
					t.Fatal("session validation must stay private")
				}
				needsRPC = true
			}
			if needsRPC != allowed[target+"/"+name] {
				t.Errorf("gateway policy disagrees with proto on %s", name)
			}
			delete(allowed, target+"/"+name)
		}
	}
	if len(allowed) > 0 {
		t.Fatalf("unknown gateway methods %v", allowed)
	}
}

// The mesh matches the fully qualified gRPC path, including the service's
// protobuf package. A correct method list alone does not guarantee access.
func TestChartRPCPaths(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm not installed")
	}
	data, err := exec.Command("helm", "template", "qingbook", "../deploy/chart", "--show-only", "templates/mesh.yaml", "--set", "search.enabled=true").Output()
	if err != nil {
		t.Fatal(err)
	}
	services := rpc.Services()
	stream := yaml.NewDecoder(bytes.NewReader(data))
	for {
		var policy struct {
			Kind     string
			Metadata struct{ Name string }
			Spec     struct {
				Rules []struct {
					To []struct {
						Operation struct{ Paths []string }
					}
				}
			}
		}
		if err := stream.Decode(&policy); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		target, ok := strings.CutSuffix(policy.Metadata.Name, "-callers")
		if !ok || policy.Kind != "AuthorizationPolicy" {
			continue
		}
		service := services[target]
		if service == nil {
			t.Fatalf("unknown or duplicate RPC policy for %s", target)
		}
		paths := map[string]bool{}
		for i := 0; i < service.Methods().Len(); i++ {
			paths["/"+string(service.FullName())+"/"+string(service.Methods().Get(i).Name())] = true
		}
		for _, rule := range policy.Spec.Rules {
			for _, to := range rule.To {
				for _, path := range to.Operation.Paths {
					if !paths[path] {
						t.Errorf("%s grants an unknown path %s", target, path)
					}
				}
			}
		}
		delete(services, target)
	}
	for target := range services {
		t.Errorf("missing RPC policy for %s", target)
	}
}

type chartContainer struct {
	EnvFrom []any `yaml:"envFrom"`
	Env     []struct {
		Name, Value string
		ValueFrom   struct {
			Ref struct{ Name, Key string } `yaml:"secretKeyRef"`
		} `yaml:"valueFrom"`
	}
}

func TestChartAssistantBoundaries(t *testing.T) {
	data, err := os.ReadFile("../deploy/chart/values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values struct {
		Callers map[string]map[string][]string
		Env     map[string]string
	}
	if err = yaml.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	var methods []string
	for _, callers := range values.Callers {
		methods = append(methods, callers["assistant"]...)
	}
	slices.Sort(methods)
	check(t, methods, []string{
		"Auth/CheckDraftOrigin", "Auth/CheckLearningOrigin", "Auth/CheckSession", "Calendar/CheckActivityEdit", "Calendar/CheckAvailability",
		"Calendar/CreateConfirmedSchedule", "Calendar/GetActivity", "Calendar/GetPlan", "Calendar/GetSchedule",
		"Calendar/ListActivityTasks", "Calendar/StageActivityTasks", "Calendar/StageEvent",
		"ConfigCenter/ReadModelConfig", "Friend/CheckDirectAccess", "Friend/CheckGreeting", "Friend/SendGreeting",
		"Group/CheckGroupAccess", "Group/GetGroupAI", "Message/CheckVisible", "Message/GetGroupContext",
		"Message/GetGroupSources", "Space/GetPost", "Space/GetSpaceAISources",
	})
	check(t, len(values.Callers["config-center"]), 1)
	for _, key := range []string{"QS_CONFIG_ADMIN_TOKEN", "QS_CONFIG_READ_TOKEN", "QS_CONFIG_MASTER_KEY", "QS_MODERATION_TOKEN"} {
		if _, exists := values.Env[key]; exists {
			t.Errorf("secret %q propagated to other services", key)
		}
	}
}

func checkDatabaseSecret(t *testing.T, name, domain string, containers []chartContainer) {
	t.Helper()
	check(t, len(containers), 1)
	check(t, len(containers[0].EnvFrom), 0)
	var secrets int
	for _, variable := range containers[0].Env {
		if variable.Name == "QS_DOMAIN" {
			check(t, variable.Value, domain)
			check(t, strings.HasPrefix(name, "relay-"), true)
		}
		ref := variable.ValueFrom.Ref
		if ref.Name == "" {
			continue
		}
		secrets++
		check(t, variable.Name, "QS_MYSQL_DSN")
		check(t, ref.Name, "qingbook-"+domain)
		check(t, ref.Key, "QS_MYSQL_DSN")
	}
	check(t, secrets, 1)
}

func TestChartScalingOwnership(t *testing.T) {
	if _, e := exec.LookPath("helm"); e != nil {
		t.Skip("Helm not installed")
	}
	for _, canary := range []string{"true", "false"} {
		payload, e := exec.Command("helm", "template", "qingbook", "../deploy/chart", "--set", "canary.enabled="+canary+",scaling.customMetrics=true").Output()
		if e != nil {
			t.Fatal(e)
		}
		for _, metric := range []string{"qs_ai_inflight", "qs_reminders"} {
			check(t, bytes.Count(payload, []byte("name: "+metric+"}")), 1)
		}
		stream := yaml.NewDecoder(bytes.NewReader(payload))
		controllers := map[string][]string{}
		workloads := map[string]bool{}
		for {
			var doc struct {
				Kind     string
				Metadata struct{ Name string }
				Spec     struct {
					Target   struct{ Name string } `yaml:"scaleTargetRef"`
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
			switch doc.Kind {
			case "Deployment":
				workloads[doc.Metadata.Name] = true
				if strings.HasPrefix(doc.Metadata.Name, "relay-") {
					checkDatabaseSecret(t, doc.Metadata.Name, strings.TrimPrefix(doc.Metadata.Name, "relay-"), doc.Spec.Template.Spec.Containers)
				}
				if domain, ok := map[string]string{"memory-worker": "memory-worker", "reminder-worker": "calendar", "space-projector": "space", "calendar-projector": "calendar", "conversation-projector": "conversation"}[doc.Metadata.Name]; ok {
					checkDatabaseSecret(t, doc.Metadata.Name, domain, doc.Spec.Template.Spec.Containers)
				}
			case "HorizontalPodAutoscaler", "ScaledObject":
				controllers[doc.Spec.Target.Name] = append(controllers[doc.Spec.Target.Name], doc.Kind)
			}
		}
		for _, name := range []string{"space", "search", "search-indexer", "calendar", "assistant", "memory-worker", "config-center", "reminder-worker", "calendar-projector", "space-projector", "relay-space", "relay-calendar", "relay-assistant"} {
			if !workloads[name] {
				t.Errorf("missing deployment %s", name)
			}
		}
		check(t, len(workloads) >= 28, true)
		check(t, workloads["friend-v2"], canary == "true")
		check(t, len(workloads), len(controllers))
		for name := range workloads {
			expected := "HorizontalPodAutoscaler"
			if name == "push" || name == "search-indexer" || strings.HasSuffix(name, "-projector") {
				expected = "ScaledObject"
			}
			if len(controllers[name]) != 1 || controllers[name][0] != expected {
				t.Fatalf("%s has invalid scaling controllers: %v", name, controllers[name])
			}
		}
	}
}

func TestChartRejectsUnroutedCanary(t *testing.T) {
	if _, e := exec.LookPath("helm"); e != nil {
		t.Skip("Helm not installed")
	}
	for _, values := range []string{"mesh.enabled=false", "canary.weight=101", "canary.weight=-1"} {
		args := []string{"template", "qingbook", "../deploy/chart", "--set", "canary.enabled=true," + values}
		diagnostic, err := exec.Command("helm", args...).CombinedOutput()
		if err == nil || !bytes.Contains(diagnostic, []byte("canary")) {
			t.Errorf("expected canary configuration error for %s, got %v %s", values, err, diagnostic)
		}
	}
}

func TestChartAsyncStorage(t *testing.T) {
	if _, e := exec.LookPath("helm"); e != nil {
		t.Skip("Helm not installed")
	}
	args := []string{"template", "qingbook", "../deploy/chart", "--set", "asyncWrites.enabled=true,messageStorage.sharded=true,messageStorage.tables=4,messageStorage.monitorReplicas=true"}
	data, err := exec.Command("helm", args...).Output()
	if err != nil {
		t.Fatal(err)
	}
	stream := yaml.NewDecoder(bytes.NewReader(data))
	roles := map[string][]string{}
	controllers := 0
	var methods []string
	for {
		var doc struct {
			Kind     string
			Metadata struct{ Name string }
			Spec     struct {
				Target   struct{ Name string } `yaml:"scaleTargetRef"`
				Triggers []struct {
					Type     string
					Metadata map[string]string
				}
				Template struct {
					Spec struct{ Containers []chartContainer }
				}
				Rules []struct {
					From []struct{ Source struct{ Principals []string } }
					To   []struct{ Operation struct{ Paths []string } }
				}
			}
		}
		if err := stream.Decode(&doc); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		name := doc.Metadata.Name
		switch doc.Kind {
		case "Deployment":
			c := doc.Spec.Template.Spec.Containers[0]
			if name == "message-writer" {
				check(t, len(c.EnvFrom), 0)
			}
			for _, v := range c.Env {
				var want string
				switch v.Name {
				case "QS_WRITE_KEYS":
					want = "qingbook-write-queue"
				case "QS_MESSAGE_PRIMARY_DSNS":
					want = "qingbook-message-primaries"
				case "QS_MESSAGE_REPLICA_DSNS":
					want = "qingbook-message-replicas"
				case "QS_MESSAGE_TABLES":
					check(t, v.Value, 4)
				case "QS_ASYNC_WRITES":
					check(t, v.Value, true)
				case "QS_MYSQL_DSN":
					if name == "message-writer" || name == "relay-message-store" {
						t.Fatal("legacy database exposed to a sharded role")
					}
					continue
				default:
					continue
				}
				if want != "" {
					check(t, v.ValueFrom.Ref.Name, want)
					check(t, v.ValueFrom.Ref.Key, v.Name)
				}
				roles[v.Name] = append(roles[v.Name], name)
			}
		case "ScaledObject", "HorizontalPodAutoscaler":
			if doc.Spec.Target.Name == "message-writer" {
				controllers++
				check(t, doc.Kind, "ScaledObject")
				check(t, len(doc.Spec.Triggers), 1)
				tr := doc.Spec.Triggers[0]
				check(t, tr.Type, "kafka")
				check(t, tr.Metadata["consumerGroup"], "qs-message-writer")
				check(t, tr.Metadata["topic"], "qs.message-writes.v1")
			}
		case "AuthorizationPolicy":
			for _, r := range doc.Spec.Rules {
				for _, from := range r.From {
					for _, principal := range from.Source.Principals {
						if strings.HasSuffix(principal, "/sa/message-writer") {
							for _, target := range r.To {
								for _, path := range target.Operation.Paths {
									methods = append(methods, path[strings.LastIndex(path, "/")+1:])
								}
							}
						}
					}
				}
			}
		}
	}
	for _, names := range roles {
		slices.Sort(names)
	}
	clients := []string{"archive-worker", "message-store", "message-writer", "relay-message-store"}
	check(t, roles["QS_MESSAGE_TABLES"], clients)
	check(t, roles["QS_MESSAGE_PRIMARY_DSNS"], clients)
	check(t, roles["QS_MESSAGE_REPLICA_DSNS"], []string{"message-store"})
	check(t, roles["QS_WRITE_KEYS"], []string{"message", "message-writer"})
	check(t, roles["QS_ASYNC_WRITES"], []string{"message", "message-writer"})
	check(t, controllers, 1)
	slices.Sort(methods)
	check(t, methods, []string{"BatchCheckGroupAccess", "BatchHidden", "CheckDirectAccess", "CheckGroupAccess", "ExistingUsers", "ReadMetadata"})
	for _, bad := range []string{"messageStorage.tables=3", "asyncWrites.topic=qs.events.v1", "asyncWrites.min=0", "asyncWrites.max=9", "asyncWrites.maxLag=0"} {
		if _, err := exec.Command("helm", append(args, "--set", bad)...).Output(); err == nil {
			t.Errorf("rendered invalid layout %s", bad)
		}
	}
}

func TestChartRedisAndPlacement(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm not installed")
	}
	data, err := exec.Command("helm", "template", "qingbook", "../deploy/chart", "--set", "readCache.enabled=true,placement.required=true,asyncWrites.enabled=true").Output()
	if err != nil {
		t.Fatal(err)
	}
	stream := yaml.NewDecoder(bytes.NewReader(data))
	var cached, authOwners []string
	for {
		var doc struct {
			Kind     string
			Metadata struct{ Name string }
			Spec     struct {
				Template struct {
					Spec struct {
						Containers []chartContainer
						Spread     []struct {
							Topology   string `yaml:"topologyKey"`
							Policy     string `yaml:"whenUnsatisfiable"`
							MinDomains int    `yaml:"minDomains"`
							Taints     string `yaml:"nodeTaintsPolicy"`
						} `yaml:"topologySpreadConstraints"`
					}
				}
			}
		}
		if err := stream.Decode(&doc); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if doc.Kind != "Deployment" {
			continue
		}
		name, spec := doc.Metadata.Name, doc.Spec.Template.Spec
		if name == "relay-auth" {
			t.Fatal("obsolete relay")
		}
		check(t, len(spec.Spread), 1)
		check(t, spec.Spread[0].Topology, "kubernetes.io/hostname")
		check(t, spec.Spread[0].Policy, "DoNotSchedule")
		check(t, spec.Spread[0].MinDomains, 2)
		check(t, spec.Spread[0].Taints, "Honor")
		c := spec.Containers[0]
		if name == "auth" {
			check(t, len(c.EnvFrom), 0)
		}
		keys := 0
		for _, v := range c.Env {
			ref := v.ValueFrom.Ref
			if ref.Name == "qingbook-auth" {
				check(t, name, "auth")
				check(t, ref.Key, v.Name)
				authOwners = append(authOwners, v.Name)
			}
			if name == "auth" && (v.Name == "QS_MYSQL_DSN" || v.Name == "QS_REDIS_URL") {
				t.Fatal("Auth received disposable or SQL credentials")
			}
			if v.Name == "QS_CACHE_KEY" || v.Name == "QS_REDIS_URL" {
				check(t, ref.Name, "qingbook-cache-"+name)
				check(t, ref.Key, v.Name)
				keys++
			}
		}
		if keys > 0 {
			check(t, keys, 2)
			cached = append(cached, name)
		}
	}
	slices.Sort(authOwners)
	slices.Sort(cached)
	check(t, authOwners, []string{"QS_AUTH_REDIS_URL", "QS_NATS_URL"})
	check(t, cached, []string{"conversation", "group", "message-store", "receipt"})
}
