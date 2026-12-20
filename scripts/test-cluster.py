"""Start a disposable two-worker kind cluster. Never use the caller's kubeconfig."""

from collections import defaultdict
from contextlib import ExitStack
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import time


def run(*args, capture=False, **kwargs):
    proc = subprocess.run(args, check=True, text=True, stdout=subprocess.PIPE if capture else None, **kwargs)
    if capture:
        return proc.stdout.strip()


def compose(*args, **kwargs):
    return run("docker", "compose", *args, **kwargs)


def kctl(*args, **kwargs):
    return run("kubectl", "--context", "kind-" + os.environ["COMPOSE_PROJECT_NAME"],
               "-n", "qingshu", *args, **kwargs)


def provision(network):
    # Copy only the fixture's role-specific connection settings. Docker DNS
    # names are not visible to pods, so translate them to private bridge IPs.
    services = json.loads(compose("config", "--format", "json", capture=True))["services"]
    hosts = {}
    for name in ("mysql", "mysql-ms0", "mysql-ms1", "minio", "nats", "redis", "auth-redis"):
        cid = compose("ps", "-q", name, capture=True)
        address = run("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                      cid, capture=True)
        if ipaddress.ip_address(address) not in network:
            raise RuntimeError("unexpected bridge for " + name)
        hosts[name] = address

    objects = []

    def add(role, **settings):
        for key, value in settings.items():
            if not value:
                raise ValueError(f"empty {role}.{key}")
            for name, ip in hosts.items():
                # Match only host:port, preserving redis:// and nats:// schemes.
                value = re.sub(r"(^|//|@|\()" + re.escape(name) + r"(?=:[0-9])", lambda m: m[1] + ip, value)
            settings[key] = value
        objects.append({"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
                        "metadata": {"name": "qingbook-" + role}, "stringData": settings})

    roles = ("auth", "gateway", "push", "user", "friend", "group", "conversation", "receipt",
             "message-store", "space", "recommendation", "calendar", "assistant", "memory-worker", "config-center")
    for role in roles:
        env = services[role]["environment"]
        keys = {"QS_NATS_URL", "QS_AUTH_REDIS_URL", "QS_MYSQL_DSN"}
        if role == "message-store":
            keys.remove("QS_MYSQL_DSN")
            add("message-primaries", QS_MESSAGE_PRIMARY_DSNS=env["QS_MESSAGE_PRIMARY_DSNS"])
        if role == "user":
            keys.add("QS_REDIS_URL")
        add(role, **{k: v for k, v in env.items() if k in keys or k.startswith("QS_S3_")})
    for role in ("group", "conversation", "message-store", "receipt"):
        add("cache-" + role, QS_REDIS_URL="redis://redis:6379", QS_CACHE_KEY=secrets.token_hex(32))
    add("write-queue", QS_WRITE_KEYS=os.environ["QS_WRITE_KEYS"])
    # Keep Secrets out of chart values, files, process arguments and logs.
    kctl("create", "-f", "-", input=json.dumps({"apiVersion": "v1", "kind": "List", "items": objects}))


def install_mesh(tmp):
    # A private test CA and a cluster-local gateway. No public load balancer,
    # external DNS or credentials from the caller are needed.
    run("istioctl", "install", "-y", "--set", "profile=default",
        "--set", "values.gateways.istio-ingressgateway.type=ClusterIP",
        "--set", "values.gateways.istio-ingressgateway.autoscaleEnabled=false",
        "--set", "values.pilot.autoscaleEnabled=false",
        "--set", "meshConfig.defaultConfig.concurrency=1",
        "--set", "values.global.proxy.resources.requests.cpu=10m",
        "--set", "values.global.proxy.resources.requests.memory=32Mi",
        "--set", "values.global.proxy.resources.limits.cpu=500m",
        "--set", "values.global.proxy.resources.limits.memory=128Mi")
    kctl("label", "namespace", "qingshu", "istio-injection=enabled")
    host = "im.example.invalid"
    cert, key = tmp / "edge.crt", tmp / "edge.key"
    run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=" + host, "-addext", "subjectAltName=DNS:" + host,
        "-keyout", key, "-out", cert, stderr=subprocess.DEVNULL)
    run("kubectl", "-n", "istio-system", "create", "secret", "tls", "qingbook-tls",
        "--cert", cert, "--key", key)
    os.environ.update(QS_EDGE_HOST=host, QS_EDGE_CA=str(cert))


def verify(mesh):
    def get(resource):
        return json.loads(kctl("get", resource, "-o", "json", capture=True))["items"]

    expected = {d["metadata"]["name"]: d["spec"]["replicas"] for d in get("deployment")}
    if "relay-auth" in expected or expected.get("message-writer") != 2 or expected.get("gateway") != 2:
        raise RuntimeError("unexpected deployment topology")
    placements, owners, gateways = defaultdict(list), defaultdict(set), []
    for pod in get("pods"):
        name = pod["metadata"]["labels"]["app"]
        if "deletionTimestamp" in pod["metadata"]:
            continue
        if not all(c["ready"] for c in pod["status"]["containerStatuses"]):
            raise RuntimeError("unready " + name)
        containers = pod["spec"]["containers"] + pod["spec"].get("initContainers", [])
        if mesh and not any(c["name"] == "istio-proxy" for c in containers):
            raise RuntimeError("missing Istio sidecar for " + name)
        placements[name].append(pod["spec"]["nodeName"])
        if name == "gateway":
            gateways.append(pod["metadata"]["name"])
        for container in pod["spec"]["containers"]:
            for source in container.get("envFrom", []):
                if name in ("auth", "memory-worker"):
                    raise RuntimeError(name + " must select its own keys explicitly")
                owners[source["secretRef"]["name"]].add(name)
            for var in container.get("env", []):
                ref = var.get("valueFrom", {}).get("secretKeyRef")
                if ref:
                    owners[ref["name"]].add(name)
                if name == "auth" and var["name"] in ("QS_MYSQL_DSN", "QS_REDIS_URL", "QS_CACHE_KEY"):
                    raise RuntimeError("unrelated credentials in Auth")
                if name == "memory-worker" and ref and ref["key"] != "QS_MYSQL_DSN":
                    raise RuntimeError("unexpected secret in the database-only memory worker")
    allowed = {"auth": {"auth"}, "write-queue": {"message", "message-writer"},
               "assistant": {"assistant", "relay-assistant"}, "memory-worker": {"memory-worker"}}
    for role in ("group", "conversation", "message-store", "receipt"):
        allowed["cache-" + role] = {role}
    for secret, roles in allowed.items():
        if owners["qingbook-" + secret] != roles:
            raise RuntimeError("unexpected recipients for " + secret)
    for name, count in expected.items():
        nodes = placements[name]
        if count != len(nodes) or len(set(nodes)) != min(2, count):
            raise RuntimeError(f"incorrect placement for {name}: {nodes}")
    print(f"Verified {len(expected)} deployments, {sum(expected.values())} pods and Secret owners", flush=True)
    return gateways


def forward(stack, tmp, resource, port=8080, namespace="qingshu"):
    # Ask the kernel for a free port. Never fall through to an unrelated
    # gateway when port-forward fails or a local Compose stack is running.
    path = tmp / resource.replace("/", "-")
    with path.open("w") as out:
        proc = subprocess.Popen(["kubectl", "-n", namespace, "--context", "kind-" + os.environ["COMPOSE_PROJECT_NAME"],
                                 "port-forward", "--address", "127.0.0.1", resource, f":{port}"],
                                stdout=out, stderr=subprocess.STDOUT)
    stack.callback(proc.wait, timeout=10)
    stack.callback(proc.terminate)
    for _ in range(100):
        if proc.poll() is not None:
            break
        match = re.search(r"Forwarding from (127\.0\.0\.1:[0-9]+) -> [0-9]+", path.read_text())
        if match:
            return match[1]
        time.sleep(0.1)
    raise RuntimeError(f"cannot forward {resource}: {path.read_text()[-512:]}")


def exercise(stack, tmp, project, network, images):
    # The control plane and both workers connect only to the test network.
    kafka = str(network[203]) + ":9092"
    override = tmp / "middleware.yaml"
    override.write_text(f"""networks:
  default: !override
    external: true
    name: {project}
services:
  kafka:
    networks:
      default: {{ipv4_address: {network[203]}}}
    environment:
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://{kafka}
""")
    parts = ["compose.yaml", "compose.replicas.yaml", "compose.async.yaml", "compose.storage.yaml",
             "compose.storage-async.yaml", str(override)]
    os.environ.update(COMPOSE_FILE=os.pathsep.join(parts), COMPOSE_PROFILES="replicas",
                      QS_WRITE_KEYS="test:" + secrets.token_hex(32), QS_PRIMARY_BUFFER_POOL="128M",
                      QS_SUBNET=str(network), KIND_EXPERIMENTAL_DOCKER_NETWORK=project,
                      KIND_EXPERIMENTAL_PROVIDER="docker")
    run("docker", "network", "create", "--subnet", str(network), project)
    stack.callback(run, "docker", "network", "rm", project)
    stack.callback(compose, "down", "--volumes", "--timeout", "45")
    jobs = ["minio-init", "kafka-init", "kafka-write-init"]
    compose("up", "-d", "mysql", "mysql-ms0", "mysql-ms1", "minio", "nats", "redis", "auth-redis", "kafka", *jobs)
    config = tmp / "kind.json"
    config.write_text(json.dumps({
        "kind": "Cluster", "apiVersion": "kind.x-k8s.io/v1alpha4",
        "networking": {"apiServerAddress": "127.0.0.1", "podSubnet": "10.225.0.0/16",
                       "serviceSubnet": "10.226.0.0/16"},
        "nodes": [{"role": r, "image": "kindest/node:v1.32.5"} for r in ("control-plane", "worker", "worker")],
    }))
    cluster = ["cluster", "--name", project, "--kubeconfig", os.environ["KUBECONFIG"]]
    stack.callback(run, "kind", "delete", *cluster)
    run("kind", "create", *cluster, "--config", config, "--wait", "180s")
    kctl("create", "namespace", "qingshu")
    archive = tmp / "images.tar"
    run("docker", "image", "save", "-o", archive, *images)
    run("kind", "load", "image-archive", archive, "--name", project, "--nodes", project + "-worker," + project + "-worker2")
    kctl("wait", "--for=condition=ready", "node", "--all", "--timeout=180s")
    for job in jobs:
        cid = compose("ps", "-aq", job, capture=True)
        if run("docker", "wait", cid, capture=True, timeout=90) != "0":
            raise RuntimeError(job + " failed")
    provision(network)
    mesh = os.environ.get("QS_CLUSTER_MESH") == "1"
    if mesh:
        install_mesh(tmp)

    values = tmp / "values.json"
    values.write_text(json.dumps({
        "registry": project, "tag": "dev", "imagePullPolicy": "Never", "kafka": {"brokers": kafka},
        "mesh": {"enabled": mesh}, "scaling": {"enabled": False}, "placement": {"required": True},
        "asyncWrites": {"enabled": True, "min": 2}, "messageStorage": {"sharded": True, "tables": 4},
        # This ingress fixture provisions no external ES or index credentials.
        "search": {"enabled": False},
        "readCache": {"enabled": True}, "env": {"QS_DB_MAX_OPEN": "8", "QS_BCRYPT_COST": "10",
                                               "QS_REGISTER_LIMIT": "2000"},
        "resources": {"requests": {"cpu": "50m", "memory": "48Mi"}, "limits": {"cpu": "1", "memory": "192Mi"}},
    }))
    chart = ["qingbook", "deploy/chart", "-n", "qingshu", "-f", values, "--kube-context", "kind-" + project]
    kctl("apply", "--dry-run=server", "-f", "-", input=run("helm", "template", *chart, capture=True), capture=True)
    try:
        run("helm", "upgrade", "--install", *chart, "--wait", "--timeout", "6m")
    except subprocess.CalledProcessError:
        kctl("get", "pods", "-o", "wide")
        raise
    first, second = verify(mesh)
    if mesh:
        os.environ["QS_EDGE_ADDR"] = forward(stack, tmp, "service/istio-ingressgateway", 443, "istio-system")
    os.environ.update(QS_TEST_HTTP="http://" + forward(stack, tmp, "pod/" + first),
                      QS_TEST_HTTP2="http://" + forward(stack, tmp, "pod/" + second),
                      QS_TEST_ASYNC="1", QS_LOAD_READERS="128", QS_LOAD_ROUNDS="4", QS_BURST_IDLE="2s")
    run("go", "test", "-timeout=7m", "-count=1", "./tests")
    run("go", "test", "-tags=load", "-timeout=6m", "-count=1", "-v", "-run=^TestPerformanceBurst$", "./tests")


def main(services):
    for binary in ("docker", "kind", "kubectl", "helm", "go", "make"):
        if not shutil.which(binary):
            raise RuntimeError("missing command " + binary)
    if not services or not all(re.fullmatch(r"[a-z0-9-]+", v) for v in services):
        raise ValueError("use make test-cluster")
    os.chdir(Path(__file__).resolve().parent.parent)
    prefix = os.environ.get("QS_CLUSTER_PREFIX", "10.204.180")
    network = ipaddress.IPv4Network(prefix + ".0/24")
    if not prefix.startswith("10.") or prefix.split(".")[1] in ("225", "226"):
        raise ValueError("use a private 10.x.y prefix outside the pod and service networks")
    project = "qs-kind-" + secrets.token_hex(8)
    if run("docker", "network", "ls", "-q", "--filter", "name=" + project, capture=True):
        raise RuntimeError("test network already exists")
    images = [f"{project}/{s}:dev" for s in services]
    with tempfile.TemporaryDirectory() as work, ExitStack() as stack:
        tmp = Path(work)
        for key in list(os.environ):
            if key.startswith(("HELM_KUBE", "QS_TEST_", "QS_BURST_", "QS_EDGE_")):
                del os.environ[key]
        os.environ.update(KUBECONFIG=str(tmp / "kind.config"), COMPOSE_PROJECT_NAME=project)
        # Only remove the tags created by this run. Never prune the builder.
        stack.callback(subprocess.run, ["docker", "image", "rm", *images], stdout=subprocess.DEVNULL)
        run("make", "images", "REGISTRY=" + project, "TAG=dev")
        exercise(stack, tmp, project, network, images)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    main(sys.argv[1:])
