#!/usr/bin/env python
# flow.py - Ack-clocked flow control for commands sent to the PCI.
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
"""
Decides *when* the bridge may send the next lighting command to the PCI, from
the PCI's own responses. It never changes *what* is sent.

The design and its default numbers come from Mitchell Johnson's Rust port of
this library, which measured a real CNI (about 195 ms to confirm a command
when healthy, explicit ``!`` replies under overload):
https://github.com/mitchell-johnson/cbus, ``rust/cbus-transport/src/flow.rs``
(commits ef784d41 "adaptive ack-clocked flow controller module", afeacf75 and
de373c5e, July 2026). Thank you, Mitchell.

Policy, as in that port:

* at most ``window`` commands wait for a confirmation at once. The window
  starts at 2 and stays within 1..4;
* the confirmation timeout is clamp(2.5 x EWMA of the measured confirmation
  latency, 0.5 s .. 2 s), so a slow PCI isn't retried while it is still
  working on the command;
* a ``!`` ("PCI cannot accept data") pauses every command for 250 ms and
  drops the window to 1; two timeouts in a row also drop it to 1; ten clean
  confirmations in a row widen it by one;
* a retry waits 1 s, then 2 s, then 4 s, each +-20 % jitter.

Differences from the port: the gap between any two commands stays at this
bridge's existing 100 ms (the port's floor is 30 ms), and retries take a
window slot like any other command.

The class holds no clock and does no I/O: callers pass the current
``time.monotonic()``, which keeps it easy to test.
"""

import random
from typing import Optional

WINDOW_INITIAL = 2
WINDOW_MIN = 1
WINDOW_MAX = 4
MIN_GAP = 0.1  # seconds between two commands (this bridge's existing rate)
RTO_FACTOR = 2.5
RTO_MIN = 0.5
RTO_MAX = 2.0
SEED_LATENCY = 0.2  # seconds, before the first confirmation is measured
EWMA_ALPHA = 0.125
BUSY_PAUSE = 0.25  # seconds every command waits after a "!"
TIMEOUTS_TO_COLLAPSE = 2
CLEAN_ACKS_TO_GROW = 10
RETRY_BACKOFF = (1.0, 2.0, 4.0)  # seconds before retry 1, 2, 3
RETRY_JITTER = 0.2


class FlowControl:
    def __init__(self, rng: Optional[random.Random] = None):
        self.window = WINDOW_INITIAL
        self.latency = SEED_LATENCY  # EWMA of the confirmation latency
        self.pause_until = 0.0
        self.last_send = None  # type: Optional[float]
        self._clean_acks = 0
        self._timeouts = 0
        self._rng = rng or random.Random()

    def timeout(self) -> float:
        """Seconds to wait for a confirmation before retrying."""
        return min(max(RTO_FACTOR * self.latency, RTO_MIN), RTO_MAX)

    def can_send(self, now: float, in_flight: int) -> bool:
        """True when the next command may be written to the PCI now."""
        if in_flight >= self.window or now < self.pause_until:
            return False
        return self.last_send is None or now - self.last_send >= MIN_GAP

    def sent(self, now: float) -> None:
        self.last_send = now

    def on_confirmation(self, latency: float) -> Optional[str]:
        """
        Record a confirmation (positive or negative: either way the PCI
        answered). Returns a log message when the window changes.
        """
        self.latency = (1 - EWMA_ALPHA) * self.latency + EWMA_ALPHA * latency
        self._timeouts = 0
        self._clean_acks += 1
        if self._clean_acks >= CLEAN_ACKS_TO_GROW and self.window < WINDOW_MAX:
            self._clean_acks = 0
            self.window += 1
            return f"window {self.window - 1} -> {self.window} after {CLEAN_ACKS_TO_GROW} clean confirmations"
        return None

    def on_timeout(self) -> Optional[str]:
        self._clean_acks = 0
        self._timeouts += 1
        if self._timeouts >= TIMEOUTS_TO_COLLAPSE and self.window > WINDOW_MIN:
            old, self.window = self.window, WINDOW_MIN
            return f"window {old} -> {self.window} after {self._timeouts} timeouts in a row"
        return None

    def on_busy(self, now: float) -> Optional[str]:
        """The PCI replied "!" (cannot accept data)."""
        self.pause_until = now + BUSY_PAUSE
        self._clean_acks = 0
        if self.window > WINDOW_MIN:
            old, self.window = self.window, WINDOW_MIN
            return f"window {old} -> {self.window} after a 'cannot accept data' reply"
        return None

    def retry_delay(self, retry: int) -> float:
        """Seconds to wait before sending retry number ``retry`` (1-based)."""
        base = RETRY_BACKOFF[min(retry, len(RETRY_BACKOFF)) - 1]
        return base * (1 + self._rng.uniform(-RETRY_JITTER, RETRY_JITTER))

    def describe(self) -> str:
        return (f"window {self.window}, confirmation latency "
                f"{self.latency * 1000:.0f} ms, timeout {self.timeout():.2f} s")
