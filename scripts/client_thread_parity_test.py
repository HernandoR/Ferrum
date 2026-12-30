"""Guard the timing-dependent Claude event sequences."""
import unittest

from client_thread_parity import missing_claude_startup, steer_cancellation_race


class MissingClaudeTest(unittest.TestCase):
    def test_only_the_reference_can_deliver_an_earlier_restore_after_failure(self):
        def event(kind, **payload):
            return dict(dispatched=True, kind="event", event=dict(type=kind, payload=payload))

        def session(phase, at):
            return event("provider-session.updated", startupPhase=phase, updatedAt=at)

        opening = [session("launch", 1), event("node.updated"), session("launch", 2), session("mcp", 3)]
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
