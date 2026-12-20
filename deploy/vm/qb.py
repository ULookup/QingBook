#!/usr/bin/env python3
"""Manage one private single-host QingBook Compose installation."""
import argparse
import getpass
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import urllib.error
import urllib.request
import warnings

FILES = ("compose.yaml", "compose.async.yaml", "compose.memory.yaml",
         "compose.observe.yaml", "compose.async-observe.yaml")
INIT = {"minio-init", "kafka-init", "kafka-write-init"}
FEATURES = ("rolling_summary", "history_search", "history_cross_thread", "history_planning")
ENDPOINT = "https://api.deepseek.com/chat/completions"


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def require_unused(project):
    label = "label=com.docker.compose.project=" + project
    for kind in ("container", "volume", "network"):
        cmd = ["docker", kind, "ls", "-aq" if kind == "container" else "-q", "--filter", label]
        require(not subprocess.check_output(cmd).strip(), "已有同名 Compose 项目或数据卷，请使用原部署目录。")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


# Admin credentials must never follow a proxy or redirect.
CLIENT = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())


def request(url, headers=None, body=None, method=None, expect=200):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data, {"Content-Type": "application/json", **(headers or {})}, method=method)
    try:
        response = CLIENT.open(req, timeout=10)
    except urllib.error.HTTPError as error:
        response = error
    except OSError:
        raise SystemExit(f"{url} 尚未就绪或连接失败。") from None
    with response:
        require(response.status == expect, f"{url} 返回 HTTP {response.status}。")
        return json.load(response)


def worker_sql(password):
    require(re.fullmatch("[0-9a-f]{64}", password), "后台账号凭据格式错误。")
    return f"""CREATE USER IF NOT EXISTS 'qs_memory_worker'@'%' IDENTIFIED BY '{password}';
GRANT SELECT,INSERT,UPDATE ON qs_assistant.assistant_personal_ai TO 'qs_memory_worker'@'%';
GRANT SELECT,DELETE ON qs_assistant.assistant_memory_facts TO 'qs_memory_worker'@'%';
GRANT SELECT,DELETE ON qs_assistant.assistant_memory_sources TO 'qs_memory_worker'@'%';
GRANT SELECT,INSERT,UPDATE,DELETE ON qs_assistant.assistant_memory_jobs TO 'qs_memory_worker'@'%';
GRANT SELECT (uid,operation_id,thread_id,created_at) ON qs_assistant.assistant_turns TO 'qs_memory_worker'@'%';
"""


class Stack:
    def __init__(self, root):
        self.root = root
        meta = json.loads((root / "vm.json").read_text())
        self.project = meta["project"]
        self.file = root / "private/runtime.env"
        require(not self.file.is_symlink() and self.file.is_file() and
                self.file.stat().st_uid == os.getuid() and self.file.stat().st_mode & 0o077 == 0,
                "私有配置必须是当前用户的私有文件。")
        self.keys = dict(line.split("=", 1) for line in self.file.read_text().splitlines())
        # Do not let a developer's exported variables override --env-file.
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("QS_", "VM_", "COMPOSE_"))}
        self.env["QS_MEMORY_ENCODER_MODEL_DIR"] = meta["model"]

    def compose(self, *args, base=False, capture=False, sql=None):
        cmd = ["docker", "compose", "-p", self.project, "--env-file", str(self.file)]
        for name in FILES:
            cmd.extend(["-f", name])
        if not base:
            cmd.extend(["-f", "compose.vm.json"])
        return subprocess.run([*cmd, *args], cwd=self.root, env=self.env, text=True, check=True,
                              input=sql, capture_output=capture or sql is not None).stdout

    def config(self):
        return json.loads(self.compose("config", "--format", "json", capture=True))

    def up(self):
        services = self.config()["services"]
        images = sorted({s["image"] for s in services.values() if s["image"].startswith("qingbook/")})
        ids = subprocess.check_output(["docker", "image", "inspect", "--format", "{{.Id}}", *images],
                                      text=True).splitlines()
        manifest = self.root / "images.json"
        current = dict(zip(images, ids, strict=True))
        if manifest.exists():
            self.containers(allow_empty=True)
            require(json.loads(manifest.read_text()) == current, "应用镜像已变化，请先核对发布版本。")
        else:
            # Two directories may have been prepared before either started.
            require_unused(self.project)
            with manifest.open("x") as out:
                json.dump(current, out, indent=2)
        up = ("up", "-d", "--no-build", "--wait", "--wait-timeout", "320")
        self.compose(*up, "mysql")
        self.compose("run", "--rm", "--no-deps", "assistant", "migrate")
        # mysql may echo the failing SQL, so keep both streams private.
        self.compose("exec", "-T", "mysql", "sh", "-ec",
                     'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot',
                     sql=worker_sql(self.keys["VM_DB_WORKER"]))
        self.compose(*up)

    def admin(self, update=None):
        headers = {"Authorization": "Bearer " + self.keys["QS_CONFIG_ADMIN_TOKEN"]}
        url = local(self.containers()["config-center"], 9090) + "/admin/v1/ai"
        return request(url, headers, update, "PUT" if update else "GET")

    def connect(self, rotate):
        before = self.admin()
        settings = before["settings"].copy()
        target = dict(enabled=True, model="deepseek-flash", endpoint=ENDPOINT, provider="openai-compatible")
        if rotate:
            require(before["has_api_key"] and target.items() <= settings.items(), "当前配置与轮换目标不一致。")
        else:
            require(not before["enabled"] and not before["has_api_key"], "已有配置，不会覆盖。")
        require(sys.stdin.isatty(), "请在交互式终端运行。")
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            key = getpass.getpass("DeepSeek API 密钥（不回显） ")
        require(re.fullmatch(r"[!-~]{16,4096}", key), "密钥格式无效。")
        settings.update(target)
        self.admin({"expected_version": before["version"], "settings": settings, "api_key": key})
        current = self.admin()
        require(current["version"] == before["version"] + 1 and current["enabled"] and
                current["has_api_key"] and current["settings"] == settings, "写入后复核失败。")
        print(f"已加密保存 deepseek-flash 配置，版本 {current['version']}，未调用外部模型。")

    def containers(self, allow_empty=False):
        ids = self.compose("ps", "--all", "--quiet", capture=True).split()
        if not ids and allow_empty:
            return {}
        require(ids, "没有找到本实例的容器。")
        rows = json.loads(subprocess.check_output(["docker", "inspect", *ids]))
        result = {}
        for row in rows:
            labels = row["Config"]["Labels"]
            require(labels["com.docker.compose.project"] == self.project and
                    Path(labels["com.docker.compose.project.working_dir"]) == self.root,
                    "发现其他目录的同名项目。")
            name = labels["com.docker.compose.service"]
            require(name not in result, "发现重复的服务实例。")
            result[name] = row
        return result

    def check(self, require_ai):
        images = json.loads((self.root / "images.json").read_text())
        services = self.config()["services"]
        rows = self.containers()
        require(rows.keys() == services.keys(), "运行清单与部署不一致。")
        apps = set()
        for name, row in rows.items():
            state = row["State"]
            if name in INIT:
                require(state["Status"] == "exited" and state["ExitCode"] == 0, name + " 初始化未成功。")
                continue
            require(state["Status"] == "running" and state.get("Health", {}).get("Status", "healthy") == "healthy",
                    name + " 尚未就绪。")
            for mapping in row["NetworkSettings"]["Ports"].values():
                require(all(x["HostIp"] == "127.0.0.1" for x in mapping or []), name + " 暴露非本机端口。")
            image = services[name]["image"]
            if image.startswith("qingbook/"):
                require(row["Image"] == images[image], name + " 镜像版本不匹配。")
                apps.add(name)
        print(f"{len(rows) - len(INIT)} 个常驻容器，{len(INIT)} 个初始化任务，应用镜像一致。")
        for gateway in ("gateway", "gateway2"):
            msg = {"protocol_version": 1, "request_id": "vm-check", "operation": "GetPersonalAI", "payload": {}}
            response = request(local(rows[gateway], 8080) + "/api/command", body=msg, expect=401)
            require(response["code"] == "UNAUTHENTICATED", gateway + " 鉴权检查失败。")
        cfg = self.admin()
        enabled = cfg["enabled"] and cfg["has_api_key"]
        on = sum(cfg["settings"].get(k) is True for k in FEATURES)
        print(f"外部模型{'已启用' if enabled else '未启用'}，Agent 开关 {on}/{len(FEATURES)}。")
        require(not require_ai or enabled and on == len(FEATURES), "模型或 Agent 功能尚未开启。")

        def ip(service):
            networks = rows[service]["NetworkSettings"]["Networks"]
            require(len(networks) == 1, "内部网络不唯一。")
            return next(iter(networks.values()))["IPAddress"]

        def private(service, port):
            return f"http://{ip(service)}:{port}"

        # Compose only checks the process state for NATS. Verify an authenticated
        # connection without publishing or subscribing to any business subject.
        auth = {"verbose": False, "user": "gateway", "pass": self.keys["VM_NATS_GATEWAY"]}
        with socket.create_connection((ip("nats"), 4222), timeout=5) as conn, conn.makefile("rb") as stream:
            require(stream.readline().startswith(b"INFO "), "NATS 握手失败。")
            conn.sendall(("CONNECT " + json.dumps(auth) + "\r\nPING\r\n").encode())
            require(stream.readline() == b"PONG\r\n", "NATS 鉴权失败。")

        vectors = request(private("memory-encoder", 8080) + "/embed",
                          {"Authorization": "Bearer " + self.keys["QS_MEMORY_ENCODER_KEY"]},
                          {"inputs": ["杭州雨天去博物馆"], "normalize": True})
        require(len(vectors[0]) == 512 and abs(sum(x * x for x in vectors[0]) - 1) < 0.01, "向量编码异常。")
        index = private("memory-index", 6333) + "/collections/qingbook_bge_zh_v15"
        headers = {"api-key": self.keys["QS_MEMORY_QDRANT_READ_KEY"]}
        require(request(index, headers)["result"]["status"] == "green", "向量索引未就绪。")
        # Restrict this probe to one synthetic ID and omit payloads and vectors.
        query = {"query": vectors[0], "limit": 1, "with_payload": False, "with_vector": False,
                 "filter": {"must": [{"has_id": ["00000000-0000-4000-8000-000000000000"]}]}}
        require(request(index + "/points/query", headers, query)["status"] == "ok", "向量查询失败。")
        es = request(private("elasticsearch", 9200) + "/_cat/indices/qingbook-*?format=json&h=health,index")
        require({"qingbook-messages-v1", "qingbook-posts-v1"} <= {x["index"] for x in es if x["health"] == "green"},
                "搜索索引未就绪。")
        require(request(local(rows["grafana"], 3000) + "/api/health")["database"] == "ok", "Grafana 异常。")
        prom = local(rows["prometheus"], 9090)
        targets = request(prom + "/api/v1/targets?state=active")["data"]["activeTargets"]
        online = {t["labels"]["service"] for t in targets if t["health"] == "up"}
        require(online == apps and len(targets) == len(apps), "Prometheus 采集尚未全部就绪。")
        print("双网关和 NATS 鉴权、向量、搜索及监控检查通过，未发送外部模型请求。")


def local(row, port):
    bindings = row["NetworkSettings"]["Ports"][f"{port}/tcp"]
    require(bindings and len(bindings) == 1 and bindings[0]["HostIp"] == "127.0.0.1", "本机端口配置异常。")
    return "http://127.0.0.1:" + bindings[0]["HostPort"]


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    actions = cli.add_subparsers(dest="command", required=True)
    for action in ("up", "stop", "ps"):
        actions.add_parser(action)
    actions.add_parser("check").add_argument("--require-ai", action="store_true")
    actions.add_parser("connect-deepseek").add_argument("--rotate", action="store_true")
    opts = cli.parse_args()
    stack = Stack(Path(__file__).resolve().parent)
    if opts.command == "up":
        stack.up()
    elif opts.command == "stop":
        stack.containers()
        stack.compose("stop", "-t", "60")
    elif opts.command == "ps":
        stack.compose("ps", "--all", "--format", "table {{.Service}}\t{{.Status}}\t{{.Ports}}")
    elif opts.command == "check":
        stack.check(opts.require_ai)
    else:
        stack.connect(opts.rotate)


if __name__ == "__main__":
    try:
        main()
    except (getpass.GetPassWarning, EOFError, KeyboardInterrupt):
        sys.exit("输入已取消。")
    except (OSError, ValueError, IndexError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        sys.exit("操作未完成，请检查配置、镜像和服务状态。 " + type(error).__name__)
