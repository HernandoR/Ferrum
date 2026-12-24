"""Regression checks for the long-thread performance fixture."""
import unittest
from unittest.mock import MagicMock

from perf_compare import open_message, run_turns


class LongThreadTest(unittest.TestCase):
    def test_prompt_respects_reference_limit_and_smaller_workloads(self):
        for pad in (1024, 120_000, 1024 * 1024):
            with self.subTest(pad=pad):
                self.assertEqual(len(open_message(pad).encode("ascii")), min(pad, 120_000))

    def test_rejected_dispatch_fails_without_waiting_for_a_run(self):
        server = MagicMock()
        client = server.connect.return_value.__enter__.return_value
        client.send.side_effect = ["1", "2"]
        client.frame.side_effect = [
            {"_tag": "Chunk", "requestId": "1", "values": [{"kind": "synchronized"}]},
            {"_tag": "Exit", "requestId": "2", "exit": {"_tag": "Failure", "cause": "Message exceeds limit"}},
        ]
        with self.assertRaisesRegex(RuntimeError, "message.dispatch failed on thread:open-0.*Message exceeds"):
            run_turns(server, "thread:open-0", 1, require=())


if __name__ == "__main__":
    unittest.main()
