import json
import time
import unittest
from unittest.mock import Mock, patch

import bot
import endpoint


class BotTests(unittest.TestCase):
    def setUp(self):
        self.api = Mock(return_value={"message_id": 55})
        self.run = Mock(return_value={"result": "ok", "streams": 7, "peer": "secret"})
        self.node = dict(role="client", host="example.org", control=True)
        self.cfg = dict(group_id=-100, owner_id=17, thread_id=9, nodes={"a": self.node})
        self.manager = bot.Manager(self.cfg, self.api, dict(id=99, username="MyBot"), self.run)
        self.msg = {"chat": {"id": -100, "type": "supergroup"}, "message_thread_id": 9,
                    "message_id": 55, "from": {"id": 17, "is_bot": False},
                    "date": int(time.time()), "text": "/menu@MyBot"}

    def click(self, data, actor=17, **changes):
        msg = dict(self.msg, **{"from": {"id": 99}}, **changes)
        self.manager.handle({"callback_query": {"id": "123", "data": data, "message": msg,
                             "from": {"id": actor, "is_bot": False}}})

    def confirm(self, verb="restart"):
        self.click(verb + ":a")
        self.run.assert_not_called()
        return self.api.call_args.kwargs["reply_markup"]["inline_keyboard"][0][0]["callback_data"]

    def test_menu(self):
        self.manager.handle({"message": self.msg})
        self.assertEqual(self.api.call_args.kwargs["message_thread_id"], 9)
        self.assertEqual(self.api.call_args.kwargs["chat_id"], -100)

    def test_reject_message(self):
        for update in [{"sender_chat": {"id": -100}}, {"from": {"id": 1, "is_bot": False}},
                       {"message_thread_id": 10}, {"date": 1}, {"text": "/menu@other"},
                       {"chat": {"type": "private", "id": -100}}, {"forward_origin": {"type": "user"}}]:
            self.manager.handle({"message": {**self.msg, **update}})
        self.api.assert_not_called()

    def test_bind_confirmation(self):
        data = self.confirm()
        self.click(data, actor=12)
        self.click(data, message_id=60)
        self.click(data, message_thread_id=5)
        self.click(data, chat={"id": -44, "type": "group"})
        self.run.assert_not_called()
        self.click(data)
        self.click(data)
        self.run.assert_called_once_with(self.node, "restart")

    def test_ack_timeout_preserves_authorization_and_confirmation(self):
        data = self.confirm()
        self.api.side_effect = [TimeoutError(), TimeoutError(), {}]
        with self.assertLogs(level="WARNING"):
            self.click(data, actor=12)
            self.run.assert_not_called()
            self.click(data)
        self.run.assert_called_once_with(self.node, "restart")

    def test_cancel(self):
        data = self.confirm("stop")
        self.click(data.replace("yes:", "no:"))
        self.click(data)
        self.run.assert_not_called()

    def test_expired(self):
        with patch("bot.time.monotonic", return_value=100):
            data = self.confirm()
        with patch("bot.time.monotonic", return_value=146):
            self.click(data)
        self.run.assert_not_called()

    def test_readonly(self):
        self.node["control"] = False
        self.click("restart:a")
        self.click("shell:a")
        self.click("check:unknown")
        self.assertFalse(self.manager.pending)
        self.run.assert_not_called()
        with self.assertRaises(ValueError):
            bot.remote(self.node, "start")

    def test_panel(self):
        self.click("node:a")
        self.run.assert_called_once_with(self.node, "tunnel-ready")
        self.assertNotIn("secret", str(self.api.call_args))
        self.assertIn("7", self.api.call_args.kwargs["text"])

    def test_alerts(self):
        for state, count in zip(["failed", "ok", "error", "error", "failed", "ok", "ok"],
                                [0, 0, 0, 1, 1, 2, 2]):
            self.run.return_value = {"result": state}
            self.manager.scan()
            self.assertEqual(self.api.call_count, count)

    def test_unrelated_alert_does_not_clear_undelivered_recovery(self):
        self.manager.nodes["b"] = dict(self.node, host="second.example.org")
        self.manager.health["a"] = (True, 2)
        self.run.side_effect = lambda node, action: {
            "result": "ok" if node is self.node else "failed"
        }
        self.api.side_effect = OSError("delivery failed")
        with self.assertRaises(OSError):
            self.manager.scan()
        self.api.side_effect = None
        self.run.side_effect = None
        self.run.return_value = {"result": "failed"}
        self.manager.scan()
        self.assertIn("b", self.api.call_args.kwargs["text"])
        self.run.side_effect = lambda node, action: {
            "result": "ok" if node is self.node else "failed"
        }
        self.manager.scan()
        self.assertEqual(self.api.call_count, 3)
        self.assertIn("✅ a", self.api.call_args.kwargs["text"])

    def test_configuration(self):
        for invalid in [{"owner_id": True}, {"group_id": 0}, {"interval": 2},
                        {"nodes": {"a": dict(self.node, host="-oProxyCommand=bad")}}]:
            with self.assertRaises(ValueError):
                bot.validate({**self.cfg, **invalid})

    @patch("endpoint.subprocess.run")
    def test_endpoint(self, run):
        for unsafe in ["restart server", "status", "stop;id", "", "--help", "stop"]:
            with self.assertRaises(ValueError):
                endpoint.execute(unsafe, "server")
        run.assert_not_called()
        run.return_value.returncode = 0
        run.return_value.stdout = json.dumps(dict(wssmux=True, role="server", peer="private",
                                                  streams=12, workers="oops"))
        self.assertEqual(endpoint.execute("tunnel-ready", "server"), {"result": "ok", "streams": 12})
        self.assertEqual(endpoint.execute("reload", "server", "control"), {"result": "ok"})
        self.assertEqual(run.call_args.args[0][-3:], ["--no-block", "reload", "wssmux@server.service"])


if __name__ == "__main__":
    unittest.main()
