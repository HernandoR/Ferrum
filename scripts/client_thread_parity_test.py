"""Guard timing-dependent Claude sequences and comparisons of independent servers."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from client_rpc_parity import Normalizer, compare_lifecycle_capabilities
from client_thread_parity import agent_mcp, missing_claude_startup, steer_cancellation_race
from fork_additions import OPTIONAL_CAPABILITY_GAPS


class LiveDataTest(unittest.TestCase):
    def test_only_valid_pressure_samples_are_volatile(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            log = root / "launch"

            def read(pressure, cpu=0, tool="t3_environment_read"):
                machine = {"pressure": pressure, "cpuUsedPercent": cpu}
                result = {"content": [{"text": json.dumps({"machine": machine})}]}
                Path(str(log) + ".mcp").write_text(json.dumps({
                    "request": {"tool": tool}, "answer": {"result": result},
                }))
                return agent_mcp(log, root)

            sample = read({"io": "none"})
            self.assertEqual(sample, read({"io": "elevated"}, 7.5))
            self.assertEqual(sample, read({"io": "severe"}))
            for other in ({"io": "invalid"}, {}, {"cpu": "none"}, {"io": "none", "extra": "none"}, None):
                self.assertNotEqual(sample, read(other))
            self.assertNotEqual(sample, read({"io": "none"}, False))
            self.assertNotEqual(read({"io": "none"}, tool="other"), read({"io": "elevated"}, tool="other"))

    def test_event_log_ids_preserve_identity_and_format(self):
        normalize = Normalizer({})
        a, b = "1234567890abcdef", "0000000000000000"
        self.assertEqual(normalize([a, a, b], "eventLogId"), ["<eventLog1>", "<eventLog1>", "<eventLog2>"])
        self.assertEqual(normalize(a, "unrelated"), a)
        self.assertEqual(normalize("bad", "eventLogId"), "bad")

    def test_lifecycle_only_delegates_exact_optional_omissions(self):
        def reply(flags):
            return {"shape": {"items": [{"payload": {"environment": {"capabilities": flags}}}]}}

        key = OPTIONAL_CAPABILITY_GAPS[0]
        for reference, rust, same in [
            ({key: "bool"}, {}, True),
            ({"other": "bool"}, {}, False),
            ({key: "string"}, {}, False),
            ({key: "bool"}, {key: "string"}, False),
            ({}, {key: "bool"}, False),
        ]:
            with redirect_stdout(StringIO()):
                compare_lifecycle_capabilities(reply(reference), reply(rust))
            self.assertEqual(reference == rust, same)


class MissingClaudeTest(unittest.TestCase):
    def test_only_the_reference_can_deliver_an_earlier_restore_after_failure(self):
        def event(kind, **payload):
            return dict(dispatched=True, kind="event", event=dict(type=kind, payload=payload))

        def session(phase, at):
            return event("provider-session.updated", startupPhase=phase, updatedAt=at)

        opening = [session("launch", 1), event("node.updated"), session("mcp", 3)]
        restore = session("launch", 4)
        failed = [event("run-attempt.updated", status="failed", completedAt=5),
                  event("turn-item.updated", type="error"), event("run.updated"),
                  event("node.updated"), event("provider-thread.updated")]
        normal = opening + [restore] + failed
        late = opening + failed + [restore]
        expected = missing_claude_startup({"items": normal}, reference=False)
        self.assertEqual(expected, missing_claude_startup({"items": normal}, reference=True))
        self.assertEqual(expected, missing_claude_startup({"items": late}, reference=True))
        with self.assertRaises(ValueError):
            missing_claude_startup({"items": late}, reference=False)
        for invalid in (opening + failed, opening + failed + [session("launch", 6)],
                        [session("launch", 1)] + normal,
                        opening + [restore] + failed[::-1], normal + [restore],
                        opening + failed + [event("checkpoint.captured"), restore]):
            with self.assertRaises(ValueError):
                missing_claude_startup({"items": invalid}, reference=True)


class SteerCancellationTest(unittest.TestCase):
    def test_only_the_observed_pair_can_move(self):
        start = ["event turn-item.updated run_interrupt_request", "event provider-turn.updated"]
        message = "event turn-item.updated user_message"
        session = "event provider-session.updated"
        end = ["event provider-turn.updated", "event provider-thread.updated"]
        reference = start + [message, session] + end
        rust = start + [session, message] + end
        self.assertTrue(steer_cancellation_race(reference, rust))
        self.assertFalse(steer_cancellation_race(rust, reference))
        self.assertFalse(steer_cancellation_race(reference[1:], rust[1:]))
        self.assertFalse(steer_cancellation_race(reference, rust[:-1]))
        self.assertFalse(steer_cancellation_race(reference, start + [session] + end))
        self.assertFalse(steer_cancellation_race(reference, rust + [message]))
        self.assertFalse(steer_cancellation_race(reference, start + [session, message] + end[::-1]))


if __name__ == "__main__":
    unittest.main()
