import importlib.util
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock


spec = importlib.util.spec_from_file_location(
    "relay", Path(__file__).with_name("alertmanager_discord_relay.py")
)
relay = importlib.util.module_from_spec(spec)
spec.loader.exec_module(relay)


def payload(status: str, severity: str) -> dict:
    return {
        "status": status,
        "commonLabels": {"alertname": "BlocknetPoolGatewayRelayStalled", "severity": severity},
        "commonAnnotations": {"summary": "late"},
        "alerts": [{"labels": {"alertname": "BlocknetPoolGatewayRelayStalled"}}],
    }


class DeliveryTests(unittest.TestCase):
    def test_resolution_edits_only_its_own_group_across_restarts(self):
        with tempfile.TemporaryDirectory() as state, mock.patch.dict(os.environ, {"STATE_DIRECTORY": state}), \
                mock.patch.object(relay.request, "urlopen") as send:
            send.return_value.__enter__.return_value.read.side_effect = [
                b'{"id":"12"}', b'{"id":"34"}', b'{"id":"12"}']
            url = "https://discord.com/api/webhooks/example/token?thread_id=99"
            for group, status in [("a", "firing"), ("b", "firing"), ("a", "resolved")]:
                relay.relay_alert(url, dict(payload(status, "critical"), groupKey=group))
            opening, _, recovery = [call.args[0] for call in send.call_args_list]
            self.assertEqual(opening.get_method(), "POST")
            self.assertIn("wait=true", opening.full_url)
            self.assertEqual(recovery.get_method(), "PATCH")
            self.assertTrue(recovery.full_url.endswith("/messages/12?thread_id=99"))
            self.assertEqual(relay.json.loads(recovery.data)["content"], "")
            self.assertEqual([p.read_text() for p in Path(state).iterdir()], ["34"])

    def test_failed_edit_keeps_reference_for_retry(self):
        with tempfile.TemporaryDirectory() as state, mock.patch.dict(os.environ, {"STATE_DIRECTORY": state}), \
                mock.patch.object(relay, "post_discord", side_effect=["123", OSError(), "123"]) as send:
            relay.relay_alert("url", dict(payload("firing", "warning"), groupKey="a"))
            recovered = dict(payload("resolved", "warning"), groupKey="a")
            with self.assertRaises(OSError):
                relay.relay_alert("url", recovered)
            relay.relay_alert("url", recovered)
            self.assertEqual(send.call_args.args[2], "123")
            self.assertFalse(list(Path(state).iterdir()))


class MentionTests(unittest.TestCase):
    def test_firing_critical_alert_pings_the_configured_user(self):
        message = relay.format_alert(payload("firing", "critical"), "1234")
        self.assertTrue(message["content"].startswith("<@1234> "))
        self.assertEqual(message["allowed_mentions"], {"parse": [], "users": ["1234"]})

    def test_warnings_and_resolutions_do_not_ping(self):
        for status, severity in [("firing", "warning"), ("resolved", "critical"), ("firing", "info")]:
            message = relay.format_alert(payload(status, severity), "1234")
            self.assertNotIn("content", message)
            self.assertEqual(message["allowed_mentions"], {"parse": []})

    def test_no_ping_without_a_user(self):
        message = relay.format_alert(payload("firing", "critical"), None)
        self.assertNotIn("content", message)

    def test_mention_user_falls_back_to_the_chain_divergence_user(self):
        with mock.patch.dict(os.environ, {"DISCORD_CHAIN_DIVERGENCE_MENTION_USER_ID": "42"}, clear=True):
            self.assertEqual(relay.critical_mention_user_id(), "42")
        with mock.patch.dict(
            os.environ,
            {"DISCORD_CRITICAL_MENTION_USER_ID": "7", "DISCORD_CHAIN_DIVERGENCE_MENTION_USER_ID": "42"},
            clear=True,
        ):
            self.assertEqual(relay.critical_mention_user_id(), "7")
        with mock.patch.dict(os.environ, {"DISCORD_CRITICAL_MENTION_USER_ID": "@everyone"}, clear=True):
            self.assertIsNone(relay.critical_mention_user_id())


if __name__ == "__main__":
    unittest.main()
