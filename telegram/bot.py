#!/usr/bin/env python3
"""Personal Telegram controller for WSSMux. Python 3.11+, standard library."""
import concurrent.futures
import json
import logging
import re
import secrets
import subprocess
import sys
import time
import tomllib
import urllib.request
from pathlib import Path

BASE = Path("/etc/wssmux-telegram")
ACTIONS = {"start": "شروع", "stop": "توقف", "restart": "راه‌اندازی مجدد", "reload": "بارگذاری مجدد"}
READ = {"tunnel-ready": "وضعیت", "ready": "تست کامل", "check": "بررسی تنظیمات"}


def validate(cfg):
    def number(n, low, high):
        return type(n) is int and low <= n <= high

    if (not number(cfg.get("group_id"), -2**52, -1)
            or not number(cfg.get("owner_id"), 1, 2**52)
            or not number(cfg.get("interval", 60), 30, 3600)
            or not number(cfg.get("thread_id", 1), 1, 2**52)
            or not 1 <= len(cfg.get("nodes", {})) <= 16):
        raise ValueError("Check group_id, owner_id, thread_id, interval and nodes")
    for name, node in cfg["nodes"].items():
        if (not re.fullmatch(r"[A-Za-z0-9_-]{1,24}", name)
                or not re.fullmatch(r"[A-Za-z0-9:][A-Za-z0-9.:-]{0,252}", node.get("host", ""))
                or not number(node.get("port", 22), 1, 65535)
                or node.get("role") not in ("client", "server")
                or type(node.get("control", False)) is not bool):
            raise ValueError("Invalid node configuration")
    return cfg


def remote(node, action):
    role = node["role"]
    if action not in READ and not (node.get("control") and action in ACTIONS):
        raise ValueError("Forbidden")
    cmd = ["/usr/bin/ssh", "-F", "/dev/null", "-T", "-oBatchMode=yes",
           "-oStrictHostKeyChecking=yes", f"-oUserKnownHostsFile={BASE}/known_hosts",
           "-oIdentitiesOnly=yes", "-oConnectTimeout=6", "-oClearAllForwardings=yes",
           "-i", str(BASE / "id_ed25519"), "-p", str(node.get("port", 22)),
           f"wm-{role}@" + node["host"], action]
    try:
        p = subprocess.run(cmd, capture_output=True, timeout=45 if action == "ready" else 15,
                           stdin=subprocess.DEVNULL, check=True)
        data = json.loads(p.stdout)
        if isinstance(data, dict) and data.get("result") in ("ok", "failed"):
            return data
    except (OSError, subprocess.SubprocessError, ValueError):
        pass
    return {"result": "error"}


class Telegram:
    def __init__(self, token):
        if not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]+", token):
            raise ValueError("Invalid token format")
        self.base = "https://api.telegram.org/bot" + token + "/"

    def __call__(self, method, **params):
        req = urllib.request.Request(self.base + method, json.dumps(params).encode(),
                                     {"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=35) as response:
            data = json.load(response)
        if not data.get("ok"):
            raise RuntimeError("Telegram request failed")
        return data["result"]

    def updates(self):
        offset = None
        while True:
            try:
                batch = self("getUpdates", offset=offset, timeout=10,
                             allowed_updates=["message", "callback_query"])
            except Exception as exc:
                logging.warning("Polling failed: %s", type(exc).__name__)
                time.sleep(5)
                continue
            for update in batch:
                offset = update["update_id"] + 1
                yield update
            yield {}


def identity(msg):
    return (msg.get("chat", {}).get("type") in ("group", "supergroup")
            and not msg.get("sender_chat") and not msg.get("forward_origin")
            and msg.get("from", {}).get("is_bot") is False
            and -10 <= time.time() - msg.get("date", 0) <= 90)


def command(msg, username):
    parts = msg.get("text", "").split("@")
    if len(parts) == 1 or (len(parts) == 2 and parts[1].lower() == username.lower()):
        return parts[0].lower()


class Manager:
    def __init__(self, cfg, api, me, run=remote):
        self.cfg, self.api, self.me, self.run = validate(cfg), api, me, run
        self.nodes = cfg["nodes"]
        self.pending = {}
        self.health = {}
        self.last = {}

    def send(self, text, rows=()):
        params = {"chat_id": self.cfg["group_id"], "text": text}
        if "thread_id" in self.cfg:
            params["message_thread_id"] = self.cfg["thread_id"]
        if rows:
            params["reply_markup"] = {"inline_keyboard": [
                [{"text": label, "callback_data": value} for label, value in row] for row in rows]}
        return self.api("sendMessage", **params)

    def menu(self):
        rows = [[(name + " · " + node["role"], "node:" + name)]
                for name, node in self.nodes.items()]
        self.send("مدیریت شخصی WSSMux\nیک سرور انتخاب کن.", [[("📊 وضعیت همه", "all")]] + rows)

    def panel(self, name, action="tunnel-ready"):
        node = self.nodes[name]
        result = self.run(node, action)
        state = result["result"]
        lines = [f"{name} · {node['role']}"]
        if state == "error":
            lines.append("⚪ ارتباط با ابزار مدیریت ناموفق بود.")
        elif state == "failed":
            lines.append("🔴 " + READ[action] + " موفق نبود.")
        elif action == "tunnel-ready":
            lines.append("🟢 تونل آماده است")
            for key, label in [("carriers", "Carrier"), ("streams", "جریان فعال"),
                               ("workers", "Worker"), ("reconnects", "اتصال مجدد"),
                               ("rss_kib", "RAM KiB"), ("sent", "ارسال B"), ("received", "دریافت B")]:
                if type(result.get(key)) is int:
                    lines.append(f"{label}  {result[key]:,}")
        else:
            lines.append("✅ " + READ[action] + " موفق بود.")
        rows = [[(label, key + ":" + name) for key, label in READ.items()]]
        if node.get("control"):
            buttons = [(label, key + ":" + name) for key, label in ACTIONS.items()]
            rows.extend([buttons[:2], buttons[2:]])
        self.send("\n".join(lines), rows + [[("بازگشت", "menu")]])

    def scan(self, report=False):
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            jobs = {name: pool.submit(self.run, node, "tunnel-ready")
                    for name, node in self.nodes.items()}
        lines = []
        delivered = {}
        for name, job in jobs.items():
            state = job.result()["result"]
            label = {"ok": "🟢 آماده", "failed": "🔴 بررسی تونل ناموفق", "error": "⚪ ارتباط مدیریت ناموفق"}[state]
            if report:
                lines.append(f"{name}  {label}")
                continue
            alert, count = self.health.get(name, (False, 0))
            count = 0 if state == "ok" else count + 1
            if alert and not count:
                lines.append(f"✅ {name} دوباره آماده است.")
                delivered[name] = (False, count)
            if not alert and count >= 2:
                lines.append(f"{name}  {label}")
                delivered[name] = (True, count)
            self.health[name] = (alert, count)
        if lines:
            self.send("\n".join(lines), [[("منو", "menu")]])
            self.health.update(delivered)

    def handle(self, update):
        query = update.get("callback_query")
        msg = (query or update).get("message", {})
        user = (query or msg).get("from", {})
        allowed = (msg.get("chat", {}).get("id") == self.cfg["group_id"]
                   and msg["chat"]["type"] in ("group", "supergroup")
                   and ("thread_id" not in self.cfg or msg.get("message_thread_id") == self.cfg["thread_id"])
                   and user.get("id") == self.cfg["owner_id"] and user.get("is_bot") is False)
        if not query:
            if allowed and identity(msg):
                cmd = command(msg, self.me["username"])
                if cmd in ("/start", "/menu", "/help"):
                    self.menu()
                elif cmd == "/status":
                    self.scan(True)
            return
        allowed = allowed and msg.get("from", {}).get("id") == self.me["id"] and msg.get("date", 0) > 0
        # A slow scan can outlive Telegram's callback acknowledgement window.
        # Access, message binding and confirmation expiry are enforced locally.
        try:
            self.api("answerCallbackQuery", callback_query_id=query["id"],
                     text="در حال بررسی…" if allowed else "دسترسی ندارید")
        except (OSError, RuntimeError, ValueError) as exc:
            logging.warning("Callback acknowledgement failed: %s", type(exc).__name__)
        if not allowed:
            return
        data = query.get("data", "")
        if data == "menu":
            return self.menu()
        if data == "all":
            return self.scan(True)
        action, _, name = data.partition(":")
        now = time.monotonic()
        if action in ("yes", "no"):
            item = self.pending.get(name)
            if not item or item[0] != msg["message_id"] or now >= item[1]:
                return self.send("تأیید منقضی شده یا قبلاً استفاده شده.")
            _, _, target, verb = self.pending.pop(name)
            if action == "no":
                return self.send("عملیات لغو شد.")
            if now - self.last.get(target, -100) < 30:
                return self.send("برای عملیات بعدی ۳۰ ثانیه صبر کن.")
            self.last[target] = now
            logging.info("owner=%s target=%s action=%s", user["id"], target, verb)
            state = self.run(self.nodes[target], verb)["result"]
            logging.info("target=%s result=%s", target, state)
            label = {"ok": "درخواست ثبت شد. وضعیت را دوباره بررسی کن.",
                     "failed": "درخواست ناموفق بود.", "error": "نتیجه نامشخص است. وضعیت را بررسی کن."}
            return self.send(f"{target} · {ACTIONS[verb]}\n{label[state]}", [[("وضعیت", "node:" + target)]])
        if name not in self.nodes:
            return
        if action == "node" or action in READ:
            return self.panel(name, "tunnel-ready" if action == "node" else action)
        if action in ACTIONS and self.nodes[name].get("control"):
            nonce = secrets.token_hex(12)
            sent = self.send(f"⚠️ {ACTIONS[action]} روی {name}؟\nممکن است ارتباط قطع شود. اعتبار ۴۵ ثانیه",
                             [[("تأیید", "yes:" + nonce), ("لغو", "no:" + nonce)]])
            self.pending = {nonce: (sent["message_id"], now + 45, name, action)}


def main():
    api = Telegram((BASE / "token").read_text().strip())
    me = api("getMe")
    if sys.argv[1:] == ["--ids"]:
        for update in api.updates():
            msg = update.get("message", {})
            if identity(msg) and command(msg, me["username"]) == "/ids":
                print("group_id =", msg["chat"]["id"], "owner_id =", msg["from"]["id"],
                      "thread_id =", msg.get("message_thread_id"), flush=True)
        return
    if sys.argv[1:]:
        raise ValueError("Unknown option")
    with (BASE / "config.toml").open("rb") as f:
        bot = Manager(tomllib.load(f), api, me)
    due = 0
    for update in api.updates():
        try:
            if update:
                bot.handle(update)
            if time.monotonic() >= due:
                due = time.monotonic() + bot.cfg.get("interval", 60)
                bot.scan()
        except Exception as exc:
            logging.warning("Operation failed: %s", type(exc).__name__)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    try:
        main()
    except Exception as exc:
        logging.error("Startup failed: %s", type(exc).__name__)
        sys.exit(1)
