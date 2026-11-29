#!/usr/bin/env python
# test_link_recovery.py - Tests for re-initialising a silent or rebooted PCI.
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

import asyncio
import time
import unittest
from unittest import mock

from cbus.daemon import cmqttd
from cbus.protocol import pciprotocol


class FakeSerial:
    out_waiting = 0


class FakeTransport:
    """Collects everything written to the PCI, with the time of each write."""

    def __init__(self):
        self.written = bytearray()
        self.write_times = []
        self.serial = FakeSerial()

    def write(self, data):
        self.written += data
        self.write_times.append(time.monotonic())

    def get_write_buffer_size(self):
        return 0

    def resets(self):
        return self.written.count(b'~')


class LinkRecoveryTest(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        # Fast init pacing so the link-monitor timings below stay short.
        patcher = mock.patch.object(pciprotocol, '_INIT_SEND_DELAY', 0.001)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.transport = FakeTransport()
        self.handler = cmqttd.CBusHandler(
            labels=None, link_check_interval=0.05, timesync_frequency=0,
            connection_lost_future=asyncio.get_running_loop().create_future())
        self.handler.connection_made(self.transport)
        await self.handler.init_done.wait()
        self.addAsyncCleanup(self._stop)

    async def _stop(self):
        self.handler.stop_link_monitor()
        self.handler.stop_queue_system()
        for task in asyncio.all_tasks():
            if task is not asyncio.current_task():
                task.cancel()

    async def _settle_init(self):
        await asyncio.sleep(0)
        await self.handler.init_done.wait()

    async def _wait_link_down(self):
        while self.handler.link_up:
            await asyncio.sleep(0.01)

    async def test_connect_resets_pci_without_confirmation_codes(self):
        self.assertEqual(3, self.transport.resets())
        # Basic-mode init frames carry no confirmation character.
        for frame in (b'A3210038\r', b'A342000E\r', b'A3300059\r'):
            self.assertIn(frame, self.transport.written)

    @mock.patch.object(pciprotocol, '_INIT_SEND_DELAY', 0.05)
    async def test_init_frames_are_paced(self):
        self.handler.stop_link_monitor()  # no probes mixed into the writes
        transport = FakeTransport()
        self.handler._transport = transport
        await self.handler.pci_reset()
        self.assertEqual(6, len(transport.write_times))
        gaps = [b - a for a, b in zip(transport.write_times, transport.write_times[1:])]
        self.assertTrue(all(g >= 0.045 for g in gaps), gaps)

    @mock.patch.object(cmqttd, '_LINK_PROBE_WAIT', 0.01)
    @mock.patch.object(cmqttd, '_LINK_REINIT_EVERY', 2)
    async def test_reinit_when_link_down_and_nothing_waiting(self):
        # Probe every ~0.06 s; down after 2 misses, re-init then and every 2 more.
        await self._wait_link_down()
        await self._settle_init()
        self.assertEqual(6, self.transport.resets())

        await asyncio.sleep(0.15)  # 2 more unanswered probes
        await self._settle_init()
        self.assertEqual(9, self.transport.resets())

    @mock.patch.object(cmqttd, '_LINK_PROBE_WAIT', 0.01)
    @mock.patch.object(cmqttd, '_LINK_REINIT_EVERY', 2)
    async def test_no_reinit_while_data_is_waiting(self):
        # A wedged USB-serial side: the probes pile up unsent.
        self.transport.serial.out_waiting = 74
        with self.assertLogs('cbus.daemon.cmqttd', 'WARNING') as logs:
            await self._wait_link_down()
            await asyncio.sleep(0.15)
        self.assertEqual(3, self.transport.resets())
        self.assertTrue(any('Not re-initialising the PCI' in m for m in logs.output))
        self.assertTrue(any('74 bytes waiting to be sent to the PCI' in m for m in logs.output))

    @mock.patch.object(cmqttd, '_LINK_PROBE_WAIT', 0.01)
    async def test_inbound_traffic_alone_does_not_keep_link_up(self):
        # Received bytes (wall switches) without any confirmation of what we
        # send: the send direction is dead, so the link must go down.
        async def chatter():
            while True:
                self.handler.data_received(b'+')
                await asyncio.sleep(0.01)
        task = asyncio.create_task(chatter())
        try:
            await asyncio.wait_for(self._wait_link_down(), 2)
        finally:
            task.cancel()

    async def test_confirmation_marks_link_up(self):
        self.handler.link_up = False
        self.handler.on_confirmation(b'h', True)
        self.assertTrue(self.handler.link_up)

    async def test_received_data_does_not_mark_link_up(self):
        self.handler.link_up = False
        self.handler.data_received(b'+')
        self.assertFalse(self.handler.link_up)

    async def test_power_up_reinitialises_once(self):
        self.handler.last_reset_time -= cmqttd._POWER_UP_SETTLE
        # The PCI sends the power-up notification twice.
        self.handler.data_received(b'++')
        await self._settle_init()
        self.assertEqual(6, self.transport.resets())

    async def test_power_up_after_own_reset_ignored(self):
        self.handler.data_received(b'+')
        await self._settle_init()
        self.assertEqual(3, self.transport.resets())

    async def test_confirmation_codes_skip_pending_ones(self):
        codes = [bytes([c]) for c in pciprotocol.CONFIRMATION_CODES]
        for code in codes[:-1]:
            self.handler.pending_confirmations[code] = object()
        self.handler._next_confirmation_index = 0
        self.assertEqual(codes[-1], self.handler._get_confirmation_code())

    async def test_commands_dropped_while_link_down(self):
        sends = []
        self.handler.lighting_group_on = lambda ga: sends.append(ga) or b'h'
        self.handler.link_up = False
        self.handler.start_queue_system()
        with self.assertLogs('cbus.daemon.cmqttd', 'WARNING') as logs:
            await self.handler.queue_command('on', 5, 'light', {}, {})
            await asyncio.sleep(0.2)
        self.assertEqual([], sends)
        self.assertTrue(any('Dropping command GA 5 on' in m for m in logs.output))

    async def test_command_retry_waits_for_backoff(self):
        sends = []
        real = self.handler.lighting_group_on
        def counting(ga):
            sends.append(time.monotonic())
            return real(ga)
        self.handler.lighting_group_on = counting
        self.handler.start_queue_system()
        await self.handler.queue_command('on', 5, 'light', {}, {})
        await asyncio.sleep(0.2)
        self.assertEqual(1, len(sends))
        # No confirmation: it times out after 0.5 s, then retries 1 s +-20 % later.
        await asyncio.sleep(1.0)
        self.assertEqual(1, len(sends))
        await asyncio.sleep(0.8)
        self.assertEqual(2, len(sends))
        self.assertGreaterEqual(sends[1] - sends[0], 0.5 + 0.8)

    async def test_confirmed_command_is_not_retried(self):
        sends = []
        real = self.handler.lighting_group_on
        def counting(ga):
            code = real(ga)
            sends.append(code)
            return code
        self.handler.lighting_group_on = counting
        self.handler.start_queue_system()
        await self.handler.queue_command('on', 5, 'light', {}, {})
        while not sends:
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.3)  # longer than the old fixed 250 ms timeout
        self.handler.on_confirmation(sends[0], True)
        await asyncio.sleep(1.5)
        self.assertEqual(1, len(sends))
        self.assertEqual({}, self.handler.pending_confirmations)

    async def test_cannot_accept_data_pauses_commands(self):
        self.handler.data_received(b'!')
        self.assertEqual(1, self.handler.flow.window)
        self.assertGreater(self.handler.flow.pause_until, time.monotonic())

    @mock.patch.object(pciprotocol, '_STATUS_SEND_DELAY', 0.03)
    async def test_level_status_requests_are_paced(self):
        self.handler.stop_link_monitor()  # no probes mixed into the writes
        before = len(self.transport.write_times)
        self.handler.request_level_status()
        await asyncio.sleep(0.4)
        times = self.transport.write_times[before:]
        self.assertEqual(8, len(times))
        gaps = [b - a for a, b in zip(times, times[1:])]
        self.assertTrue(all(g >= 0.025 for g in gaps), gaps)

    async def test_cannot_accept_data_counted_and_warned_once(self):
        with self.assertLogs('cbus.protocol.pciprotocol', 'WARNING') as logs:
            self.handler.data_received(b'!')
            self.handler.data_received(b'!')
        self.assertEqual(2, self.handler.pci_busy_count)
        self.assertEqual(1, len(logs.records))
        self.assertIn("2 'cannot accept data' replies",
                      self.handler._tx_backlog_note())

    def test_note_before_anything_received(self):
        note = self.handler._tx_backlog_note()
        self.assertIn('nothing received from the PCI yet', note)
        self.assertIn("0 'cannot accept data' replies", note)

    def test_tx_backlog_note(self):
        self.transport.serial.out_waiting = 7
        self.assertEqual(7, self.handler.tx_backlog())
        note = self.handler._tx_backlog_note()
        self.assertIn('7 bytes waiting', note)
        self.assertIn('flow control window 2', note)

    def test_tx_backlog_unknown_without_serial(self):
        self.transport.serial = None
        self.assertIsNone(self.handler.tx_backlog())
        self.assertNotIn('bytes waiting', self.handler._tx_backlog_note())


if __name__ == '__main__':
    unittest.main()
