#!/usr/bin/env python
# test_flow.py - Tests for the ack-clocked command flow control.
#
# This library is free software: you can redistribute it and/or modify
# it under the terms of the GNU Lesser General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This library is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU Lesser General Public License for more details.
#
# You should have received a copy of the GNU Lesser General Public License
# along with this library.  If not, see <http://www.gnu.org/licenses/>.

import random
import unittest

from cbus.daemon import flow
from cbus.daemon.flow import FlowControl


class FlowControlTest(unittest.TestCase):

    def setUp(self):
        self.f = FlowControl(rng=random.Random(1))

    def test_timeout_is_clamped(self):
        self.assertAlmostEqual(0.5, self.f.timeout())  # 2.5 x 200 ms seed
        self.f.latency = 0.05
        self.assertEqual(flow.RTO_MIN, self.f.timeout())
        self.f.latency = 3
        self.assertEqual(flow.RTO_MAX, self.f.timeout())

    def test_latency_is_smoothed(self):
        self.f.on_confirmation(1.0)
        self.assertAlmostEqual(0.2 * 0.875 + 1.0 * 0.125, self.f.latency)

    def test_window_limits_commands_in_flight(self):
        self.assertTrue(self.f.can_send(10.0, 1))
        self.assertFalse(self.f.can_send(10.0, flow.WINDOW_INITIAL))

    def test_minimum_gap_between_commands(self):
        self.f.sent(10.0)
        self.assertFalse(self.f.can_send(10.05, 0))
        self.assertTrue(self.f.can_send(10.11, 0))

    def test_window_grows_after_clean_confirmations(self):
        for _ in range(flow.CLEAN_ACKS_TO_GROW - 1):
            self.assertIsNone(self.f.on_confirmation(0.2))
        self.assertIsNotNone(self.f.on_confirmation(0.2))
        self.assertEqual(3, self.f.window)
        for _ in range(5 * flow.CLEAN_ACKS_TO_GROW):
            self.f.on_confirmation(0.2)
        self.assertEqual(flow.WINDOW_MAX, self.f.window)

    def test_two_timeouts_in_a_row_collapse_the_window(self):
        self.assertIsNone(self.f.on_timeout())
        self.assertEqual(flow.WINDOW_INITIAL, self.f.window)
        self.assertIsNotNone(self.f.on_timeout())
        self.assertEqual(flow.WINDOW_MIN, self.f.window)

    def test_a_confirmation_between_timeouts_resets_the_count(self):
        self.f.on_timeout()
        self.f.on_confirmation(0.2)
        self.f.on_timeout()
        self.assertEqual(flow.WINDOW_INITIAL, self.f.window)

    def test_busy_reply_pauses_and_collapses(self):
        self.assertIsNotNone(self.f.on_busy(10.0))
        self.assertEqual(flow.WINDOW_MIN, self.f.window)
        self.assertFalse(self.f.can_send(10.2, 0))
        self.assertTrue(self.f.can_send(10.25, 0))

    def test_retry_backoff_with_jitter(self):
        for retry, base in ((1, 1.0), (2, 2.0), (3, 4.0), (4, 4.0)):
            for _ in range(20):
                delay = self.f.retry_delay(retry)
                self.assertGreaterEqual(delay, base * 0.8)
                self.assertLessEqual(delay, base * 1.2)


if __name__ == '__main__':
    unittest.main()
