#!/usr/bin/env python3
# cmqttd.py - MQTT connector for C-Bus
# Copyright 2019-2020 Michael Farrell <micolous+git@gmail.com>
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
from asyncio import get_event_loop, run, Queue, QueueEmpty, create_task, sleep
from argparse import ArgumentParser, FileType
from collections import deque
from dataclasses import dataclass, field
import json
import logging
import signal
import time
from typing import Any, BinaryIO, Dict, Optional, Text, TextIO

import paho.mqtt.client as mqtt

try:
    from serial_asyncio import create_serial_connection
except ImportError:
    async def create_serial_connection(*_, **__):
        raise ImportError('Serial device support requires pyserial-asyncio')

from cbus.common import (MIN_GROUP_ADDR, MAX_GROUP_ADDR, CONFIRMATION_CODES,
                         check_ga, Application)
from cbus.daemon.flow import FlowControl
from cbus.paho_asyncio import AsyncioHelper
from cbus.protocol.pciprotocol import PCIProtocol
from cbus.toolkit.cbz import CBZ


logger = logging.getLogger(__name__)

_BINSENSOR_TOPIC_PREFIX = 'homeassistant/binary_sensor/cbus_'
_LIGHT_TOPIC_PREFIX = 'homeassistant/light/cbus_'
_SWITCH_TOPIC_PREFIX = 'homeassistant/switch/cbus_'
_TOPIC_SET_SUFFIX = '/set'
_TOPIC_CONF_SUFFIX = '/config'
_TOPIC_STATE_SUFFIX = '/state'
_META_TOPIC = 'homeassistant/binary_sensor/cbus_cmqttd'

# Bridge status, published on the meta device's state topic. 'online' only
# while the PCI is answering. Used as the availability topic for every entity
# and as the MQTT last will, so a dead process also shows as 'offline'.
_STATUS_TOPIC = _META_TOPIC + _TOPIC_STATE_SUFFIX
_STATUS_ONLINE = 'online'
_STATUS_OFFLINE = 'offline'

# Link monitor
_LINK_PROBE_WAIT = 15  # Seconds to wait for the PCI to acknowledge a probe
_LINK_PROBE_FAILURES = 2  # Unanswered probes in a row before the link is down
_LINK_REINIT_EVERY = 4  # While the link is down, re-initialise the PCI every this many unanswered probes
_POWER_UP_SETTLE = 10  # Seconds after a PCI reset in which power-up notifications are ignored

# MQTT reconnect backoff (seconds)
_MQTT_RECONNECT_MIN = 1
_MQTT_RECONNECT_MAX = 60

# Device type constants
_DEVICE_TYPE_LIGHT = 'light'
_DEVICE_TYPE_LIGHT_NON_DIMMABLE = 'light_non_dimmable'
_DEVICE_TYPE_SWITCH = 'switch'
_DEVICE_TYPE_BINARY_SENSOR = 'binary_sensor'
_DEVICE_TYPE_IGNORE = 'ignore'


def ga_range():
    return range(MIN_GROUP_ADDR, MAX_GROUP_ADDR + 1)


def get_topic_group_address(topic: Text) -> int:
    """Gets the group address for the given topic."""
    # Support multiple topic prefixes
    prefixes = [
        _LIGHT_TOPIC_PREFIX,
        _SWITCH_TOPIC_PREFIX,
        _BINSENSOR_TOPIC_PREFIX,
    ]
    
    for prefix in prefixes:
        if topic.startswith(prefix) and topic.endswith(_TOPIC_SET_SUFFIX):
            ga = int(topic[len(prefix):].split('/', maxsplit=1)[0])
            check_ga(ga)
            return ga
    
    raise ValueError(
        f'Invalid topic {topic}, must start with a known prefix and end with {_TOPIC_SET_SUFFIX}')


def set_topic(group_addr: int) -> Text:
    """Gets the Set topic for a group address."""
    return _LIGHT_TOPIC_PREFIX + str(group_addr) + _TOPIC_SET_SUFFIX


def state_topic(group_addr: int) -> Text:
    """Gets the State topic for a group address."""
    return _LIGHT_TOPIC_PREFIX + str(group_addr) + _TOPIC_STATE_SUFFIX


def conf_topic(group_addr: int) -> Text:
    """Gets the Config topic for a group address."""
    return _LIGHT_TOPIC_PREFIX + str(group_addr) + _TOPIC_CONF_SUFFIX


def bin_sensor_state_topic(group_addr: int) -> Text:
    """Gets the Binary Sensor State topic for a group address."""
    return _BINSENSOR_TOPIC_PREFIX + str(group_addr) + _TOPIC_STATE_SUFFIX


def bin_sensor_conf_topic(group_addr: int) -> Text:
    """Gets the Binary Sensor Config topic for a group address."""
    return _BINSENSOR_TOPIC_PREFIX + str(group_addr) + _TOPIC_CONF_SUFFIX


def get_device_type(group_addr: int, device_types: Dict[int, str]) -> str:
    """Get device type for a group address, defaulting to dimmable light."""
    return device_types.get(group_addr, _DEVICE_TYPE_LIGHT)


def conf_topic_for_device(group_addr: int, device_type: str) -> Text:
    """Get config topic based on device type."""
    if device_type == _DEVICE_TYPE_SWITCH:
        return _SWITCH_TOPIC_PREFIX + str(group_addr) + _TOPIC_CONF_SUFFIX
    elif device_type == _DEVICE_TYPE_BINARY_SENSOR:
        return _BINSENSOR_TOPIC_PREFIX + str(group_addr) + _TOPIC_CONF_SUFFIX
    else:  # light or light_non_dimmable (both use light topic)
        return conf_topic(group_addr)


def set_topic_for_device(group_addr: int, device_type: str) -> Text:
    """Get set topic based on device type (command topic).
    
    Note: For simplicity, all device types use the light set topic for commands.
    """
    return set_topic(group_addr)


def state_topic_for_device(group_addr: int, device_type: str) -> Text:
    """Get state topic based on device type."""
    if device_type == _DEVICE_TYPE_SWITCH:
        return _SWITCH_TOPIC_PREFIX + str(group_addr) + _TOPIC_STATE_SUFFIX
    elif device_type == _DEVICE_TYPE_BINARY_SENSOR:
        return bin_sensor_state_topic(group_addr)
    else:  # light or light_non_dimmable (both use light topic)
        return state_topic(group_addr)


@dataclass
class QueuedCommand:
    """Represents a command waiting to be sent or verified"""
    command_type: str  # 'on', 'off', 'ramp'
    group_addr: int
    device_type: str
    params: dict = field(default_factory=dict)  # brightness, transition_time, etc.
    confirmation_code: Optional[bytes] = None
    timestamp: float = 0  # When command was sent
    retry_count: int = 0
    max_retries: int = 3
    is_retry: bool = False  # True if this is a retry (for priority)
    not_before: float = 0  # monotonic() time before which a retry isn't sent
    mqtt_state_update: Optional[dict] = None  # State to publish to HA after success


class CBusHandler(PCIProtocol):
    """
    Glue to wire events from the PCI onto MQTT
    """
    mqtt_api = None

    def __init__(self, labels: Optional[Dict[int, Text]], 
                 device_types: Optional[Dict[int, str]] = None, 
                 link_check_interval: int = 60,
                 *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.labels = (
            labels if labels is not None else {})  # type: Dict[int, Text]
        self.device_types = (
            device_types if device_types is not None else {})  # type: Dict[int, str]
        
        # Queue system
        self.command_queue = Queue()  # FIFO queue for new commands
        self.retry_queue = deque()  # Priority queue for retries (FIFO within retries)
        self.pending_confirmations = {}  # confirmation_code -> QueuedCommand
        self.queue_processor_task = None
        self.timeout_watchdog_task = None
        self.queue_lock = None  # Will be initialized as asyncio.Lock when loop is available
        self._queue_running = False

        # Pacing of commands from the PCI's own responses (cbus/daemon/flow.py)
        self.flow = FlowControl()

        # Link monitor
        self.link_check_interval = link_check_interval  # 0 = disabled
        self.link_up = True  # False once the PCI stops answering probes
        self.link_monitor_task = None
        # monotonic() time of the last confirmation of anything we sent, and
        # the confirmation code of the probe in flight.
        self.last_confirmation_time = None  # type: Optional[float]
        self._probe_code = None  # type: Optional[bytes]


    def on_lighting_group_ramp(self, source_addr, group_addr, duration, level):
        if not self.mqtt_api:
            return
        device_type = get_device_type(group_addr, self.device_types)
        
        # Log but don't publish for ignored devices
        if device_type == _DEVICE_TYPE_IGNORE:
            logger.info(f"Received CBUS ramp event for ignored device GA {group_addr}, ignoring")
            return
        
        self.mqtt_api.lighting_group_ramp(
            source_addr, group_addr, duration, level, device_type)

    def on_lighting_group_on(self, source_addr, group_addr):
        if not self.mqtt_api:
            return
        device_type = get_device_type(group_addr, self.device_types)
        
        # Log but don't publish for ignored devices
        if device_type == _DEVICE_TYPE_IGNORE:
            logger.info(f"Received CBUS on event for ignored device GA {group_addr}, ignoring")
            return
        
        self.mqtt_api.lighting_group_on(source_addr, group_addr, device_type)

    def on_lighting_group_off(self, source_addr, group_addr):
        if not self.mqtt_api:
            return
        device_type = get_device_type(group_addr, self.device_types)
        
        # Log but don't publish for ignored devices
        if device_type == _DEVICE_TYPE_IGNORE:
            logger.info(f"Received CBUS off event for ignored device GA {group_addr}, ignoring")
            return
        
        self.mqtt_api.lighting_group_off(source_addr, group_addr, device_type)

    # TODO: on_lighting_group_terminate_ramp

    def on_clock_request(self, source_addr):
        self.clock_datetime()

    def on_pci_power_up(self):
        """The PCI has rebooted and lost its settings - initialise it again."""
        super().on_pci_power_up()
        last_reset = self.last_reset_time
        if last_reset is not None and time.monotonic() - last_reset < _POWER_UP_SETTLE:
            # The PCI sends the notification twice, and may send it after our
            # own reset: only act once.
            return
        self.reinitialise_pci("PCI power-up notification")
        create_task(self._initial_level_sync())

    def connection_made(self, transport) -> None:
        """Called when CBUS connection is made - start link monitor."""
        super().connection_made(transport)
        self.start_link_monitor()

    def _get_confirmation_code(self):
        """
        Skips codes still awaiting a confirmation (and the probe's), so a late
        reply can't be matched to the wrong command once the 20 codes wrap.
        From Warren2006's fork: https://github.com/Warren2006/cbus2ha commit
        61ea3079 (October 2026).
        """
        code = super()._get_confirmation_code()
        for _ in range(len(CONFIRMATION_CODES) - 1):
            if code not in self.pending_confirmations and code != self._probe_code:
                break
            code = super()._get_confirmation_code()
        return code

    def on_pci_cannot_accept_data(self):
        super().on_pci_cannot_accept_data()
        change = self.flow.on_busy(time.monotonic())
        if change:
            logger.info(f"Flow control: {change}; pausing commands for 250 ms")

    def connection_lost(self, exc: Optional[Exception]) -> None:
        """Called when CBUS connection is lost - stop queue system."""
        self.stop_link_monitor()
        self.stop_queue_system()
        super().connection_lost(exc)

    # Queue system methods
    
    async def queue_command(self, command_type: str, group_addr: int,
                           device_type: str, params: dict, mqtt_state: dict):
        """
        Enqueue a command for processing.
        
        :param command_type: 'on', 'off', or 'ramp'
        :param group_addr: Group address
        :param device_type: Device type string
        :param params: Command parameters (brightness, duration, etc.)
        :param mqtt_state: State to publish to HA after successful confirmation
        """
        cmd = QueuedCommand(
            command_type=command_type,
            group_addr=group_addr,
            device_type=device_type,
            params=params,
            mqtt_state_update=mqtt_state,
            timestamp=0,
            retry_count=0,
            max_retries=3,
            is_retry=False
        )
        
        await self.command_queue.put(cmd)
        logger.debug(f"Queued command: GA {group_addr} {command_type}")

    def _send_queued_command(self, cmd: QueuedCommand) -> Optional[bytes]:
        """
        Sends a queued command to CBUS and returns the confirmation code.
        This is synchronous - the lighting methods are blocking.
        """
        try:
            if cmd.command_type == 'on':
                conf_code = self.lighting_group_on(cmd.group_addr)
                return conf_code
            elif cmd.command_type == 'off':
                conf_code = self.lighting_group_off(cmd.group_addr)
                return conf_code
            elif cmd.command_type == 'ramp':
                conf_code = self.lighting_group_ramp(
                    cmd.group_addr, cmd.params['duration'], cmd.params['level'])
                return conf_code
        except Exception as e:
            logger.error(f"Error sending command GA {cmd.group_addr} {cmd.command_type}: {e}", exc_info=e)
            return None

    def _next_ready_retry(self, now: float) -> Optional[QueuedCommand]:
        """The oldest retry whose backoff has passed, removed from the queue."""
        for cmd in self.retry_queue:
            if cmd.not_before <= now:
                self.retry_queue.remove(cmd)
                return cmd
        return None

    def _schedule_retry(self, cmd: QueuedCommand, why: str) -> None:
        cmd.retry_count += 1
        cmd.is_retry = True
        cmd.confirmation_code = None
        cmd.timestamp = 0
        delay = self.flow.retry_delay(cmd.retry_count)
        cmd.not_before = time.monotonic() + delay
        self.retry_queue.append(cmd)
        logger.info(f"Scheduling {why} retry {cmd.retry_count}/{cmd.max_retries} "
                    f"for GA {cmd.group_addr} in {delay:.1f} s")

    async def _queue_processor(self):
        """
        Sends queued commands to the PCI, retries first, when flow control
        allows (cbus/daemon/flow.py: a window of commands awaiting
        confirmation, at least 100 ms apart, paused after a "!").

        While the link is down a command is dropped rather than sent: the PCI
        isn't taking data, so it would only queue behind the backlog and fire
        late, or never. Adapted from Warren2006's fork, which discards queued
        commands when the C-Bus connection drops:
        https://github.com/Warren2006/cbus2ha commit 61ea3079.
        """
        self._queue_running = True
        logger.info("Queue processor started")

        # Ensure lock is initialized
        if self.queue_lock is None:
            from asyncio import Lock
            self.queue_lock = Lock()

        while self._queue_running:
            try:
                now = time.monotonic()
                if (not self.init_done.is_set()
                        or not self.flow.can_send(now, len(self.pending_confirmations))):
                    await sleep(0.02)
                    continue

                cmd = self._next_ready_retry(now)
                if cmd is not None:
                    logger.info(f"Processing retry {cmd.retry_count}/{cmd.max_retries} for GA {cmd.group_addr}: {cmd.command_type}")
                else:
                    try:
                        cmd = self.command_queue.get_nowait()
                    except QueueEmpty:
                        await sleep(0.05)
                        continue

                if not self.link_up:
                    logger.warning(f"Dropping command GA {cmd.group_addr} {cmd.command_type}: "
                                   f"the C-Bus link is down")
                    continue

                # Send command to CBUS (synchronous call)
                confirmation_code = self._send_queued_command(cmd)
                self.flow.sent(time.monotonic())

                if confirmation_code:
                    # Track for confirmation matching
                    async with self.queue_lock:
                        cmd.confirmation_code = confirmation_code
                        cmd.timestamp = time.monotonic()
                        self.pending_confirmations[confirmation_code] = cmd

                    logger.debug(f"Sent command GA {cmd.group_addr} {cmd.command_type}, waiting for confirmation {confirmation_code!r}")
                else:
                    # No confirmation requested or error
                    logger.warning(f"Command GA {cmd.group_addr} {cmd.command_type} returned no confirmation code")
                    # Treat as immediate failure, retry if possible
                    if cmd.retry_count < cmd.max_retries:
                        self._schedule_retry(cmd, "send")
                    else:
                        logger.error(f"Command GA {cmd.group_addr} {cmd.command_type} failed after {cmd.max_retries} attempts (no confirmation)")

            except Exception as e:
                logger.error(f"Queue processor error: {e}", exc_info=e)
                await sleep(0.1)

        logger.info("Queue processor stopped")

    async def _timeout_watchdog(self):
        """
        Retries commands whose confirmation hasn't arrived within the flow
        controller's timeout: 2.5 x the measured confirmation latency,
        between 0.5 s and 2 s (cbus/daemon/flow.py). Checks every 50 ms.
        """
        logger.info("Timeout watchdog started")

        if self.queue_lock is None:
            from asyncio import Lock
            self.queue_lock = Lock()

        while self._queue_running:
            await sleep(0.05)  # Check every 50ms

            current_time = time.monotonic()
            limit = self.flow.timeout()
            timed_out = []

            async with self.queue_lock:
                for conf_code, cmd in list(self.pending_confirmations.items()):
                    if current_time - cmd.timestamp > limit:
                        timed_out.append((conf_code, cmd))
                        del self.pending_confirmations[conf_code]

            # Handle timeouts outside the lock
            for conf_code, cmd in timed_out:
                logger.info(f"Confirmation timeout for GA {cmd.group_addr} {cmd.command_type} "
                            f"(code {conf_code!r}, {limit:.2f} s)")
                change = self.flow.on_timeout()
                if change:
                    logger.info(f"Flow control: {change}")

                if cmd.retry_count < cmd.max_retries:
                    self._schedule_retry(cmd, "timeout")
                else:
                    logger.error(f"Command GA {cmd.group_addr} {cmd.command_type} timed out after {cmd.max_retries} retries")
                    # Don't update Home Assistant state

        logger.info("Timeout watchdog stopped")

    def start_queue_system(self):
        """Start the queue processor and timeout watchdog."""
        if self._queue_running:
            return
        
        # Initialize queue lock
        from asyncio import Lock
        if self.queue_lock is None:
            self.queue_lock = Lock()
        
        loop = get_event_loop()
        self.queue_processor_task = create_task(self._queue_processor())
        self.timeout_watchdog_task = create_task(self._timeout_watchdog())
        logger.info("Queue system started")

    def stop_queue_system(self):
        """Stop the queue processor and timeout watchdog."""
        self._queue_running = False
        if self.queue_processor_task:
            self.queue_processor_task.cancel()
        if self.timeout_watchdog_task:
            self.timeout_watchdog_task.cancel()
        logger.info("Queue system stopped")

    # Link monitor methods

    def start_link_monitor(self):
        """Start the link monitor (if enabled)."""
        if self.link_check_interval <= 0 or self.link_monitor_task:
            return
        self.link_monitor_task = create_task(self._link_monitor())
        logger.info(f"Link monitor started (check interval {self.link_check_interval}s)")

    def stop_link_monitor(self):
        """Stop the link monitor."""
        if self.link_monitor_task:
            self.link_monitor_task.cancel()
            self.link_monitor_task = None
            logger.info("Link monitor stopped")

    async def _link_monitor(self):
        """
        Detects a PCI that has stopped taking our data.

        The evidence is a confirmation of something we sent, not just any
        received byte: wall-switch traffic can keep arriving while the send
        direction is dead. The idea is from Warren2006's fork, which matches
        the probe's own confirmation code
        (https://github.com/Warren2006/cbus2ha commit 61ea3079); here any
        confirmation arriving after the probe counts. When nothing
        has been confirmed for link_check_interval seconds, the monitor sends
        a probe the PCI must confirm. After _LINK_PROBE_FAILURES unanswered
        probes in a row the link is marked down, which makes every entity
        unavailable in Home Assistant. The next confirmation marks it up.
        """
        failures = 0
        while True:
            await sleep(self.link_check_interval)

            last_conf = self.last_confirmation_time
            if last_conf is not None and time.monotonic() - last_conf < self.link_check_interval:
                failures = 0
                continue

            probe_time = time.monotonic()
            try:
                self._probe_code = self.send_link_probe()
            except Exception as e:
                logger.warning(f"Could not send link probe: {e}")
            await sleep(_LINK_PROBE_WAIT)

            last_conf = self.last_confirmation_time
            if last_conf is not None and last_conf >= probe_time:
                failures = 0
                continue

            failures += 1
            logger.warning(f"Link probe unanswered ({failures}/{_LINK_PROBE_FAILURES})")
            if failures >= _LINK_PROBE_FAILURES:
                self._set_link_state(False)
                if (failures - _LINK_PROBE_FAILURES) % _LINK_REINIT_EVERY == 0:
                    self._reinitialise_if_taking_data(failures)

    def _reinitialise_if_taking_data(self, failures: int):
        """
        Re-initialises a silent PCI, unless data is still waiting to be sent
        to it. A backlog means the USB/serial side itself has stopped taking
        data: a re-init can't reach the PCI and only adds to the queue (as
        Warren2006 pointed out about this fork). In the ten wedges since
        October 2026 in which it ran, a re-init never cleared one; only a
        USB-level reset did.
        A PCI that rebooted, by contrast, leaves no backlog.
        """
        if self.tx_backlog():
            logger.warning(f"Not re-initialising the PCI ({failures} probes unanswered): "
                           f"the USB/serial side is not taking data, so a re-init would only "
                           f"add to the queue; recovery needs a USB-level reset"
                           f"{self._tx_backlog_note()}")
            return
        self.reinitialise_pci(f"{failures} probes unanswered")

    def reinitialise_pci(self, reason: str):
        """
        Re-sends the PCI initialisation done on connect (reset, application
        address, interface options) without closing the connection.

        A PCI that has rebooted comes back in basic mode with its interface
        options cleared, and sends no bus traffic or confirmations until it is
        initialised again. Reopening the port would also do that, but closing a
        USB-serial port whose device has stopped responding can hang, and can
        take the USB host controller down with it.
        """
        logger.warning(f"Re-initialising PCI ({reason}){self._tx_backlog_note()}")
        try:
            self.pci_reset()
        except Exception as e:
            logger.error(f"PCI re-initialisation failed: {e}", exc_info=e)

    def _tx_backlog_note(self) -> str:
        """
        Describes the state of the link, for log messages, from data the
        bridge already holds (nothing is read from the device):

        * the bytes the PCI has not taken yet. A backlog that keeps growing
          means the USB/serial device is not accepting data; none means the
          PCI takes data but does not answer;
        * how long ago the last byte arrived from the PCI and how many have
          arrived since connect. Bytes still arriving while the backlog grows
          means only the send direction has stopped;
        * how many times the PCI replied that it cannot accept data.
        """
        parts = []
        backlog = self.tx_backlog()
        if backlog is not None:
            parts.append(f"{backlog} bytes waiting to be sent to the PCI")
        if self.last_rx_time is None:
            parts.append("nothing received from the PCI yet")
        else:
            age = time.monotonic() - self.last_rx_time
            parts.append(f"last byte from the PCI {age:.0f} s ago "
                         f"({self.rx_bytes} bytes received since connect)")
        parts.append(f"{self.pci_busy_count} 'cannot accept data' replies")
        parts.append(f"flow control {self.flow.describe()}")
        return "; " + "; ".join(parts)

    def _set_link_state(self, up: bool):
        """Record a link state change and publish it to Home Assistant."""
        if self.link_up == up:
            return
        self.link_up = up
        if up:
            logger.warning("C-Bus link recovered: PCI is answering again")
        else:
            logger.error(f"C-Bus link DOWN: PCI has not answered {_LINK_PROBE_FAILURES} "
                         f"probes in a row (PCI or USB/serial path not responding)"
                         f"{self._tx_backlog_note()}")
        self.publish_availability()

    def publish_availability(self):
        """Publish the bridge status (online/offline) if MQTT is connected."""
        if self.mqtt_api is not None:
            self.mqtt_api.publish_status(
                _STATUS_ONLINE if self.link_up else _STATUS_OFFLINE)

    def on_confirmation(self, code: bytes, success: bool):
        """
        Handle PCI confirmation responses - matches codes to queued commands.
        """
        # Call parent first (for logging)
        super().on_confirmation(code, success)

        # Any confirmation proves the PCI is taking our data.
        now = time.monotonic()
        self.last_confirmation_time = now
        if code == self._probe_code:
            self._probe_code = None
        if not self.link_up:
            self._set_link_state(True)
            # States may have changed while the link was down - resync HA
            try:
                self.request_level_status()
            except Exception as e:
                logger.error(f"Level sync after link recovery failed: {e}", exc_info=e)

        # Match confirmation to pending command
        async def handle_confirmation():
            if self.queue_lock is None:
                from asyncio import Lock
                self.queue_lock = Lock()
            
            async with self.queue_lock:
                if code not in self.pending_confirmations:
                    # This is expected for system commands (time sync, etc.)
                    # that aren't tracked in the queue
                    logger.debug(f"Received confirmation {code!r} with no matching pending command (likely system command)")
                    return
                
                cmd = self.pending_confirmations[code]
                del self.pending_confirmations[code]

            # Positive or negative, the PCI answered: a latency sample.
            change = self.flow.on_confirmation(now - cmd.timestamp)
            if change:
                logger.info(f"Flow control: {change}")

            if success:
                # Command succeeded - update Home Assistant state
                logger.info(f"Command confirmed: GA {cmd.group_addr} {cmd.command_type} (confirmation {code!r})")
                
                if self.mqtt_api and cmd.mqtt_state_update:
                    # Update Home Assistant state
                    if cmd.command_type == 'on':
                        self.mqtt_api.lighting_group_on(
                            None, cmd.group_addr, cmd.device_type)
                    elif cmd.command_type == 'off':
                        self.mqtt_api.lighting_group_off(
                            None, cmd.group_addr, cmd.device_type)
                    elif cmd.command_type == 'ramp':
                        self.mqtt_api.lighting_group_ramp(
                            None, cmd.group_addr,
                            cmd.params['duration'], cmd.params['level'],
                            cmd.device_type)
            else:
                # Command failed - retry if possible
                logger.info(f"Command failed: GA {cmd.group_addr} {cmd.command_type} (confirmation {code!r})")
                
                if cmd.retry_count < cmd.max_retries:
                    self._schedule_retry(cmd, "failed-command")
                else:
                    logger.error(f"Command GA {cmd.group_addr} {cmd.command_type} failed after {cmd.max_retries} retries")
                    # Don't update Home Assistant state - it stays as-is
        
        # Schedule in event loop (since we're in callback context)
        try:
            loop = get_event_loop()
            if loop.is_running():
                # Schedule async function
                asyncio.ensure_future(handle_confirmation(), loop=loop)
            else:
                # If loop not running, try to run it
                try:
                    loop.run_until_complete(handle_confirmation())
                except RuntimeError:
                    # Loop already running in another thread, schedule it
                    asyncio.ensure_future(handle_confirmation())
        except RuntimeError:
            # No event loop available, try to get/create one
            try:
                loop = get_event_loop()
                asyncio.ensure_future(handle_confirmation(), loop=loop)
            except RuntimeError:
                logger.error("Cannot schedule confirmation handler: no event loop available")


class MqttClient(mqtt.Client):
    """
    MQTT client driven by AsyncioHelper. paho only reconnects by itself in
    loop_forever()/loop_start(), so reconnection is handled here.
    """
    _reconnect_task = None
    _stopping = False

    def connect_with_retry(self, host: str, port: int, keepalive: int):
        """Connect to the broker, retrying in the background if it is unreachable."""
        self.connect_async(host, port, keepalive)
        try:
            self.reconnect()
        except OSError as e:
            logger.warning(f"MQTT broker {host}:{port} unreachable: {e}")
            self.schedule_reconnect()

    def schedule_reconnect(self):
        """Start the reconnect loop unless it is already running."""
        if self._stopping:
            return
        if self._reconnect_task and not self._reconnect_task.done():
            return
        self._reconnect_task = create_task(self._reconnect_loop())

    async def _reconnect_loop(self):
        """Reconnect with exponential backoff until connected or stopping."""
        delay = _MQTT_RECONNECT_MIN
        while not self._stopping:
            await sleep(delay)
            try:
                logger.info("Reconnecting to MQTT broker...")
                if self.reconnect() == mqtt.MQTT_ERR_SUCCESS:
                    return
            except OSError as e:
                logger.warning(f"MQTT reconnect failed: {e}")
            delay = min(delay * 2, _MQTT_RECONNECT_MAX)

    def stop(self, userdata: CBusHandler):
        """Clean shutdown: publish offline, then disconnect without reconnecting."""
        self._stopping = True
        if self._reconnect_task:
            self._reconnect_task.cancel()
        # A clean DISCONNECT suppresses the last will, so publish offline first
        self.publish_status(_STATUS_OFFLINE)
        self.disconnect()

    def on_disconnect(self, client, userdata: CBusHandler, rc):
        if self._stopping or rc == mqtt.MQTT_ERR_SUCCESS:
            return
        logger.warning(f"Disconnected from MQTT broker (rc={rc}), reconnecting")
        self.schedule_reconnect()

    def on_connect(self, client, userdata: CBusHandler, flags, rc):
        if rc != mqtt.CONNACK_ACCEPTED:
            logger.error(f"MQTT broker refused connection: {mqtt.connack_string(rc)}")
            return
        logger.info('Connected to MQTT broker')
        userdata.mqtt_api = self
        
        # Start queue system
        userdata.start_queue_system()
        
        # Subscribe to set topics for all device types (except ignored and binary sensors)
        topics = []
        for ga in ga_range():
            device_type = get_device_type(ga, userdata.device_types)
            
            # Skip ignored devices (no subscriptions)
            if device_type == _DEVICE_TYPE_IGNORE:
                continue
            
            # Skip binary sensors (read-only, no commands)
            if device_type == _DEVICE_TYPE_BINARY_SENSOR:
                continue
            
            # Subscribe to light set topic (used for all lights)
            topics.append((set_topic(ga), 2))
            # Also subscribe to switch topics (Home Assistant might send commands to these)
            topics.append((_SWITCH_TOPIC_PREFIX + str(ga) + _TOPIC_SET_SUFFIX, 2))
        
        self.subscribe(topics)
        self.publish_all_lights(userdata.labels, userdata.device_types)
        userdata.publish_availability()

    def on_message(self, client, userdata: CBusHandler, msg: mqtt.MQTTMessage):
        """Handle a message from an MQTT subscription."""
        # Check if it's a set topic (any device type)
        if not msg.topic.endswith(_TOPIC_SET_SUFFIX):
            return

        try:
            ga = get_topic_group_address(msg.topic)
        except ValueError:
            # Invalid group address
            logging.error(f'Invalid group address in topic {msg.topic}')
            return

        # Get device type for this group address
        device_type = get_device_type(ga, userdata.device_types)
        
        # Reject commands for ignored devices
        if device_type == _DEVICE_TYPE_IGNORE:
            logger.info(f"Received command for ignored device GA {ga}, ignoring")
            return
        
        # Reject commands for binary sensors (read-only)
        if device_type == _DEVICE_TYPE_BINARY_SENSOR:
            logger.info(f"Received command for read-only binary sensor GA {ga}, ignoring")
            return

        # https://www.home-assistant.io/integrations/light.mqtt/#json-schema
        # Home Assistant sends JSON for lights, but plain strings ("ON"/"OFF") for switches
        try:
            payload = json.loads(msg.payload)
        except (json.JSONDecodeError, ValueError):
            # If JSON parsing fails, treat as plain string (for switches)
            # Home Assistant sends "ON" or "OFF" as plain strings for switches
            try:
                payload_str = msg.payload.decode('utf-8').strip().upper()
                if payload_str in ('ON', 'OFF'):
                    payload = {'state': payload_str}
                else:
                    logging.error(f'Invalid payload format in {msg.topic}: {msg.payload}')
                    return
            except (AttributeError, UnicodeDecodeError):
                # If payload is already a string or decode fails, try direct conversion
                payload_str = str(msg.payload).strip().upper()
                if payload_str in ('ON', 'OFF', '"ON"', '"OFF"'):
                    # Remove quotes if present
                    payload_str = payload_str.strip('"\'')
                    payload = {'state': payload_str}
                else:
                    logging.error(f'Invalid payload format in {msg.topic}: {msg.payload}')
                    return
        except Exception as e:
            logging.error(f'Unexpected error parsing payload in {msg.topic}: {e}', exc_info=e)
            return

        light_on = payload['state'].upper() == 'ON'
        brightness = int(payload.get('brightness', 255))

        # Clamp brightness for non-dimmable lights and switches
        if device_type in (_DEVICE_TYPE_LIGHT_NON_DIMMABLE, _DEVICE_TYPE_SWITCH):
            # Only full on or off
            brightness = 255 if light_on else 0
        else:
            # Normal brightness clamping for dimmable lights
            if brightness < 0:
                brightness = 0
            if brightness > 255:
                brightness = 255

        transition_time = int(payload.get('transition', 0))
        if transition_time < 0:
            transition_time = 0

        # For non-dimmable lights and switches, ignore transition
        if device_type in (_DEVICE_TYPE_LIGHT_NON_DIMMABLE, _DEVICE_TYPE_SWITCH):
            transition_time = 0

        # Queue command for processing (state will be updated after confirmation)
        async def enqueue_command():
            if light_on:
                if brightness == 255 and transition_time == 0:
                    # lighting on
                    mqtt_state = {
                        'state': 'ON',
                        'brightness': 255,
                        'transition': 0,
                        'device_type': device_type
                    }
                    await userdata.queue_command(
                        'on', ga, device_type, {}, mqtt_state)
                else:
                    # ramp
                    mqtt_state = {
                        'state': 'ON' if brightness > 0 else 'OFF',
                        'brightness': brightness,
                        'transition': transition_time,
                        'device_type': device_type
                    }
                    await userdata.queue_command(
                        'ramp', ga, device_type,
                        {'duration': transition_time, 'level': brightness},
                        mqtt_state)
            else:
                # lighting off
                if transition_time > 0:
                    # ramp down to 0 over the transition period
                    mqtt_state = {
                        'state': 'OFF',
                        'brightness': 0,
                        'transition': transition_time,
                        'device_type': device_type
                    }
                    await userdata.queue_command(
                        'ramp', ga, device_type,
                        {'duration': transition_time, 'level': 0},
                        mqtt_state)
                else:
                    # immediate off
                    mqtt_state = {
                        'state': 'OFF',
                        'brightness': 0,
                        'transition': 0,
                        'device_type': device_type
                    }
                    await userdata.queue_command(
                        'off', ga, device_type, {}, mqtt_state)
        
        # Schedule command in event loop (on_message is sync callback)
        try:
            loop = get_event_loop()
            if loop.is_running():
                asyncio.ensure_future(enqueue_command(), loop=loop)
            else:
                # Try to run it
                try:
                    loop.run_until_complete(enqueue_command())
                except RuntimeError:
                    # Loop already running, schedule it
                    asyncio.ensure_future(enqueue_command())
        except RuntimeError:
            # No event loop available
            try:
                loop = get_event_loop()
                asyncio.ensure_future(enqueue_command(), loop=loop)
            except RuntimeError:
                logger.error(f"Cannot queue command GA {ga}: no event loop available")

    def publish(self, topic: Text, payload: Dict[Text, Any]):
        """Publishes a payload as JSON."""
        payload = json.dumps(payload)
        return super().publish(topic, payload, 1, True)

    def publish_status(self, status: Text):
        """Publishes the bridge status (online/offline), retained."""
        return super().publish(_STATUS_TOPIC, status, 1, True)

    def publish_all_lights(self, labels: Dict[int, Text], 
                          device_types: Dict[int, str]):
        """Publishes configuration for all devices based on their types."""
        # Meta-device which holds all the C-Bus group addresses
        self.publish(_META_TOPIC + _TOPIC_CONF_SUFFIX, {
            '~': _META_TOPIC,
            'name': 'cbus2ha',
            'unique_id': 'cbus2ha',
            'stat_t': '~' + _TOPIC_STATE_SUFFIX,  # bridge status (online/offline)
            'payload_on': _STATUS_ONLINE,
            'payload_off': _STATUS_OFFLINE,
            'device_class': 'connectivity',
            'entity_category': 'diagnostic',
            'device': {
                'identifiers': ['cbus2ha'],
                'sw_version': 'cbus2ha https://github.com/wazza-aus/cbus2ha',
                'name': 'cbus2ha',
                'manufacturer': 'Clipsal CBus Home Automation',
                'model': 'cbus2ha',
            },
        })

        for ga in ga_range():
            device_type = get_device_type(ga, device_types)

            # Remove configs left over from a previous type (or from before the
            # group was ignored), so Home Assistant drops the old entity
            self._clear_stale_configs(ga, device_type)
            
            # Skip ignored devices completely
            if device_type == _DEVICE_TYPE_IGNORE:
                continue
            
            name = labels.get(ga, f'C-Bus {device_type.replace("_", " ").title()} {ga:03d}')
            
            if device_type == _DEVICE_TYPE_LIGHT:
                self._publish_light_config(ga, name, dimmable=True)
            elif device_type == _DEVICE_TYPE_LIGHT_NON_DIMMABLE:
                self._publish_light_config(ga, name, dimmable=False)
            elif device_type == _DEVICE_TYPE_SWITCH:
                self._publish_switch_config(ga, name)
            elif device_type == _DEVICE_TYPE_BINARY_SENSOR:
                self._publish_binary_sensor_config(ga, name)

    def _clear_stale_configs(self, ga: int, device_type: str):
        """
        Clear retained discovery configs this group no longer uses.
        Changing a group's type (e.g. light -> switch) or ignoring it would
        otherwise leave the old retained config behind, and Home Assistant
        would keep a stale duplicate entity. An empty retained payload removes
        both the retained message and the entity.
        """
        active = (None if device_type == _DEVICE_TYPE_IGNORE
                  else conf_topic_for_device(ga, device_type))
        for topic in (conf_topic(ga),
                      _SWITCH_TOPIC_PREFIX + str(ga) + _TOPIC_CONF_SUFFIX,
                      bin_sensor_conf_topic(ga)):
            if topic != active:
                super().publish(topic, '', 1, True)

    def _publish_light_config(self, ga: int, name: str, dimmable: bool = True):
        """Publish light entity configuration."""
        config = {
            'name': name,
            'unique_id': f'cbus_light_{ga}',
            'cmd_t': set_topic(ga),
            'stat_t': state_topic(ga),
            'avty_t': _STATUS_TOPIC,
            'schema': 'json',
            'brightness': dimmable,  # Key difference!
            'device': {
                'identifiers': [f'cbus_light_{ga}'],
                'connections': [['cbus_group_address', str(ga)]],
                'sw_version': 'cbus2ha https://github.com/wazza-aus/cbus2ha',
                'name': f'C-Bus Light {ga:03d}',
                'manufacturer': 'Clipsal CBus Home Automation',
                'model': 'cbus2ha',
                'via_device': 'cbus2ha',
            },
        }
        # Add supported_color_modes based on dimmable capability
        if dimmable:
            config['supported_color_modes'] = ['brightness']
        else:
            config['supported_color_modes'] = ['onoff']
        self.publish(conf_topic(ga), config)

    def _publish_switch_config(self, ga: int, name: str):
        """Publish switch entity configuration."""
        topic = _SWITCH_TOPIC_PREFIX + str(ga) + _TOPIC_CONF_SUFFIX
        self.publish(topic, {
            'name': name,
            'unique_id': f'cbus_switch_{ga}',
            'cmd_t': _SWITCH_TOPIC_PREFIX + str(ga) + _TOPIC_SET_SUFFIX,
            'stat_t': _SWITCH_TOPIC_PREFIX + str(ga) + _TOPIC_STATE_SUFFIX,
            'avty_t': _STATUS_TOPIC,
            'schema': 'json',
            'device': {
                'identifiers': [f'cbus_switch_{ga}'],
                'connections': [['cbus_group_address', str(ga)]],
                'sw_version': 'cbus2ha https://github.com/wazza-aus/cbus2ha',
                'name': f'C-Bus Switch {ga:03d}',
                'manufacturer': 'Clipsal CBus Home Automation',
                'model': 'cbus2ha',
                'via_device': 'cbus2ha',
            },
        })

    def _publish_binary_sensor_state_tracker(self, ga: int, name: str):
        """Publish binary sensor for state tracking (existing behavior)."""
        self.publish(bin_sensor_conf_topic(ga), {
            'name': f'{name} (as binary sensor)',
            'unique_id': f'cbus_bin_sensor_{ga}',
            'stat_t': bin_sensor_state_topic(ga),
            'avty_t': _STATUS_TOPIC,
            'device': {
                'identifiers': [f'cbus_bin_sensor_{ga}'],
                'connections': [['cbus_group_address', str(ga)]],
                'sw_version': 'cbus2ha https://github.com/wazza-aus/cbus2ha',
                'name': f'C-Bus Light {ga:03d}',
                'manufacturer': 'Clipsal CBus Home Automation',
                'model': 'cbus2ha',
                'via_device': 'cbus2ha',
            },
        })

    def _publish_binary_sensor_config(self, ga: int, name: str):
        """Publish binary sensor entity configuration (read-only)."""
        self.publish(bin_sensor_conf_topic(ga), {
            'name': name,
            'unique_id': f'cbus_binary_sensor_{ga}',
            'stat_t': bin_sensor_state_topic(ga),
            'avty_t': _STATUS_TOPIC,
            'device': {
                'identifiers': [f'cbus_binary_sensor_{ga}'],
                'connections': [['cbus_group_address', str(ga)]],
                'sw_version': 'cbus2ha https://github.com/wazza-aus/cbus2ha',
                'name': f'C-Bus Binary Sensor {ga:03d}',
                'manufacturer': 'Clipsal CBus Home Automation',
                'model': 'cbus2ha',
                'via_device': 'cbus2ha',
            },
        })

    def publish_binary_sensor(self, group_addr: int, state: bool):
        payload = 'ON' if state else 'OFF'
        return super().publish(
            bin_sensor_state_topic(group_addr), payload, 1, True)

    def lighting_group_on(self, source_addr: Optional[int], group_addr: int,
                          device_type: Optional[str] = None):
        """Relays a lighting-on event from CBus to MQTT."""
        if device_type is None:
            device_type = _DEVICE_TYPE_LIGHT  # Default for backward compatibility
        
        # Binary sensors only publish to binary sensor topic
        if device_type == _DEVICE_TYPE_BINARY_SENSOR:
            self.publish_binary_sensor(group_addr, True)
            return
        
        state_topic_str = state_topic_for_device(group_addr, device_type)
        
        # Switches need plain string state updates, lights need JSON
        if device_type == _DEVICE_TYPE_SWITCH:
            # Publish plain string for switches
            super().publish(state_topic_str, 'ON', 1, True)
        else:
            # Publish JSON for lights
            payload = {
                'state': 'ON',
                'brightness': 255,
                'transition': 0,
                'cbus_source_addr': source_addr,
            }
            # Set color_mode based on whether light is dimmable
            if device_type == _DEVICE_TYPE_LIGHT_NON_DIMMABLE:
                payload['color_mode'] = 'onoff'
            else:
                payload['color_mode'] = 'brightness'
            self.publish(state_topic_str, payload)

    def lighting_group_off(self, source_addr: Optional[int], group_addr: int,
                           device_type: Optional[str] = None):
        """Relays a lighting-off event from CBus to MQTT."""
        if device_type is None:
            device_type = _DEVICE_TYPE_LIGHT
        
        # Binary sensors only publish to binary sensor topic
        if device_type == _DEVICE_TYPE_BINARY_SENSOR:
            self.publish_binary_sensor(group_addr, False)
            return
        
        state_topic_str = state_topic_for_device(group_addr, device_type)
        
        # Switches need plain string state updates, lights need JSON
        if device_type == _DEVICE_TYPE_SWITCH:
            # Publish plain string for switches
            super().publish(state_topic_str, 'OFF', 1, True)
        else:
            # Publish JSON for lights
            payload = {
                'state': 'OFF',
                'brightness': 0,
                'transition': 0,
                'cbus_source_addr': source_addr,
            }
            # Set color_mode based on whether light is dimmable
            if device_type == _DEVICE_TYPE_LIGHT_NON_DIMMABLE:
                payload['color_mode'] = 'onoff'
            else:
                payload['color_mode'] = 'brightness'
            self.publish(state_topic_str, payload)

    def lighting_group_ramp(self, source_addr: Optional[int], group_addr: int,
                           duration: int, level: int, device_type: Optional[str] = None):
        """Relays a lighting-ramp event from CBus to MQTT."""
        if device_type is None:
            device_type = _DEVICE_TYPE_LIGHT
        
        # Binary sensors only publish to binary sensor topic
        if device_type == _DEVICE_TYPE_BINARY_SENSOR:
            self.publish_binary_sensor(group_addr, level > 0)
            return
        
        state_topic_str = state_topic_for_device(group_addr, device_type)
        state = 'OFF' if level == 0 else 'ON'
        
        # Switches need plain string state updates, lights need JSON
        if device_type == _DEVICE_TYPE_SWITCH:
            # Publish plain string for switches
            super().publish(state_topic_str, state, 1, True)
        else:
            # Publish JSON for lights
            payload = {
                'state': state,
                'brightness': level,
                'transition': duration,
                'cbus_source_addr': source_addr,
            }
            # Set color_mode based on whether light is dimmable
            if device_type == _DEVICE_TYPE_LIGHT_NON_DIMMABLE:
                payload['color_mode'] = 'onoff'
            else:
                payload['color_mode'] = 'brightness'
            self.publish(state_topic_str, payload)


def read_auth(client: mqtt.Client, auth_file: TextIO):
    """Reads authentication from a file."""
    username = auth_file.readline().strip()
    password = auth_file.readline().strip()
    client.username_pw_set(username, password)


def read_cbz_labels(cbz_file: BinaryIO) -> Dict[int, Text]:
    """Reads group address names from a given Toolkit CBZ file."""
    labels = {}  # type: Dict[int, Text]
    cbz = CBZ(cbz_file)

    # TODO: support multiple networks/applications
    # Look for 1 direct network
    networks = [n for n in cbz.installation.project.network
                if n.interface.interface_type != 'bridge']
    if len(networks) != 1:
        logger.warning('Expected exactly 1 non-bridge network in project file, '
                       'got %d instead! Labels will be unavailable.',
                       len(networks))
        return labels

    # Look for
    applications = [a for a in networks[0].applications
                    if a.address == Application.LIGHTING]
    if len(applications) != 1:
        logger.warning('Could not find lighting application %x in project '
                       'file. Labels will be unavailable.',
                       Application.LIGHTING)
        return labels

    for group in applications[0].groups:
        name = group.tag_name.strip()

        # Ignore default names
        if not name or name in ('<Unused>', f'Group {group.address}'):
            continue

        labels[group.address] = name

    return labels


async def _main():
    parser = ArgumentParser()

    group = parser.add_argument_group('Logging options')
    group.add_argument(
        '-l', '--log-file',
        dest='log', default=None,
        help='Destination to write logs [default: stdout]')

    group.add_argument(
        '-v', '--verbosity',
        dest='verbosity', default='INFO', choices=(
            'CRITICAL', 'ERROR', 'WARNING', 'INFO', 'DEBUG'),
        help='Verbosity of logging to emit [default: %(default)s]')

    group = parser.add_argument_group('MQTT options')
    group.add_argument(
        '-b', '--broker-address',
        required=True,
        help='Address of the MQTT broker')

    group.add_argument(
        '-p', '--broker-port',
        type=int, default=0,
        help='Port to use to connect to the MQTT broker. [default: 8883 if '
             'using TLS (default), otherwise 1883]')

    group.add_argument(
        '--broker-keepalive',
        type=int, default=60, metavar='SECONDS',
        help='Send a MQTT keep-alive message every n seconds. Most people '
             'should not need to change this. [default: %(default)s seconds]')

    group.add_argument(
        '--broker-disable-tls',
        action='store_true',
        help='Disables TLS [default: TLS is enabled]. Setting this option is '
             'insecure.')

    group.add_argument(
        '-A', '--broker-auth',
        type=FileType('rt'),
        help='File containing the username and password to authenticate to the '
             'MQTT broker with. The first line in the file is the username, '
             'and the second line is the password. The file must be UTF-8 '
             'encoded. If not specified, authentication will be disabled '
             '(insecure!)')

    group.add_argument(
        '-c', '--broker-ca',
        help='Path to directory containing CA certificates to trust. If not '
             'specified, the default (Python) CA store is used instead.')

    group.add_argument(
        '-k', '--broker-client-cert',
        help='Path to PEM-encoded client certificate (public part). If not '
             'specified, client authentication will not be used. Must also '
             'supply the private key (-K).')

    group.add_argument(
        '-K', '--broker-client-key',
        help='Path to PEM-encoded client key (private part). If not '
             'specified, client authentication will not be used. Must also '
             'supply the public key (-k). If this file is encrypted, Python '
             'will prompt for the password at the command-line.')

    group = parser.add_argument_group(
        'C-Bus PCI options', 'You must specify exactly one of these options:')
    group = group.add_mutually_exclusive_group(required=True)

    group.add_argument(
        '-s', '--serial',
        dest='serial', default=None, metavar='DEVICE',
        help='Device node that the PCI is connected to. USB PCIs act as a '
             'cp210x USB-serial adapter. (example: -s /dev/ttyUSB0)')

    group.add_argument(
        '-t', '--tcp',
        dest='tcp', default=None, metavar='ADDR:PORT',
        help='IP address and TCP port where the C-Bus CNI or PCI is located '
             '(eg: -t 192.0.2.1:10001)')

    group = parser.add_argument_group('Time settings')
    group.add_argument(
        '-T', '--timesync', metavar='SECONDS',
        dest='timesync', type=int, default=300,
        help='Send time synchronisation packets every n seconds '
             '(or 0 to disable). [default: %(default)s seconds]')

    group.add_argument(
        '-C', '--no-clock',
        dest='no_clock', action='store_true',
        default=False,
        help='Do not respond to Clock Request SAL messages with the system '
             'time (ie: do not provide the CBus network the time when '
             'requested). Enable if your machine does not have a reliable '
             'time source, or you have another device on the CBus network '
             'providing time services. [default: %(default)s]')

    group = parser.add_argument_group('Link monitoring')
    group.add_argument(
        '--link-check-interval', metavar='SECONDS',
        dest='link_check_interval', type=int, default=60,
        help='Probe the PCI when nothing has been received for this many '
             'seconds, and mark all entities unavailable if it stops '
             'answering (or 0 to disable). [default: %(default)s seconds]')

    group = parser.add_argument_group('Label options')

    group.add_argument(
        '-P', '--project-file',
        type=FileType('rb'),
        help='Path to a C-Bus Toolkit project backup file (CBZ or XML) '
             'containing labels for group addresses to use. If not supplied, '
             'generated names like "C-Bus Light 001" will be used instead.'
    )

    group = parser.add_argument_group('Device type configuration')
    group.add_argument(
        '--non-dimmable-lights',
        dest='non_dimmable_lights', default='',
        help='Comma-separated list of group addresses for non-dimmable lights '
             '(e.g., "26,65,81")')
    group.add_argument(
        '--switches',
        dest='switches', default='',
        help='Comma-separated list of group addresses for switches '
             '(e.g., "15,90")')
    group.add_argument(
        '--binary-sensors',
        dest='binary_sensors', default='',
        help='Comma-separated list of group addresses for binary sensors '
             '(read-only state tracking, e.g., "10,20,30")')
    group.add_argument(
        '--ignore',
        dest='ignore', default='',
        help='Comma-separated list of group addresses to ignore '
             '(no MQTT discovery or subscriptions, e.g., "5,15,25")')

    option = parser.parse_args()

    if bool(option.broker_client_cert) != bool(option.broker_client_key):
        return parser.error(
            'To use client certificates, both -k and -K must be specified.')

    global_logger = logging.getLogger('cbus')
    global_logger.setLevel(option.verbosity)
    logging.basicConfig(level=option.verbosity, filename=option.log)
    
    # Ensure the module logger (cbus.daemon.cmqttd) inherits the correct level
    # This fixes queue system logs not appearing - the module logger is created
    # at import time (line 42) before basicConfig is called, so we need to
    # explicitly ensure it has the right level
    logger.setLevel(option.verbosity)

    loop = get_event_loop()
    connection_lost_future = loop.create_future()
    labels = (read_cbz_labels(option.project_file)
              if option.project_file else None)

    # Parse device type configurations
    device_types = {}  # group_addr -> device_type_string

    def parse_device_list(ga_list_str: str, device_type: str):
        """Parse comma-separated group addresses and assign device type."""
        if not ga_list_str:
            return
        for ga_str in ga_list_str.split(','):
            try:
                ga = int(ga_str.strip())
                check_ga(ga)
                device_types[ga] = device_type
            except (ValueError, TypeError):
                logger.warning(f'Invalid group address in {device_type}: {ga_str}')

    parse_device_list(option.non_dimmable_lights, _DEVICE_TYPE_LIGHT_NON_DIMMABLE)
    parse_device_list(option.switches, _DEVICE_TYPE_SWITCH)
    parse_device_list(option.binary_sensors, _DEVICE_TYPE_BINARY_SENSOR)
    parse_device_list(option.ignore, _DEVICE_TYPE_IGNORE)

    def factory():
        return CBusHandler(
            timesync_frequency=option.timesync,
            handle_clock_requests=not option.no_clock,
            connection_lost_future=connection_lost_future,
            labels=labels,
            device_types=device_types,
            link_check_interval=option.link_check_interval,
        )

    max_retries = 30
    retry_delay = 10  # seconds
    for attempt in range(1, max_retries + 1):
        try:
            if option.serial:
                transport, protocol = await create_serial_connection(
                    loop, factory, option.serial, baudrate=9600)
            elif option.tcp:
                addr = option.tcp.split(':', 2)
                transport, protocol = await loop.create_connection(
                    factory, addr[0], int(addr[1]))
            break
        except OSError as e:
            if attempt == max_retries:
                logger.error(
                    f'Failed to connect to C-Bus after {max_retries} attempts, '
                    f'giving up: {e}')
                raise
            logger.warning(
                f'C-Bus connection attempt {attempt}/{max_retries} failed: {e} '
                f'— retrying in {retry_delay}s')
            await sleep(retry_delay)

    mqtt_client = MqttClient(userdata=protocol)
    if option.broker_auth:
        read_auth(mqtt_client, option.broker_auth)
    if option.broker_disable_tls:
        logging.warning('Transport security disabled!')
        port = option.broker_port or 1883
    else:
        tls_args = {}
        if option.broker_ca:
            tls_args['ca_certs'] = option.broker_ca
        if option.broker_client_cert:
            tls_args['certfile'] = option.broker_client_cert
            tls_args['keyfile'] = option.broker_client_key
        mqtt_client.tls_set(**tls_args)
        port = option.broker_port or 8883

    mqtt_client.will_set(_STATUS_TOPIC, _STATUS_OFFLINE, 1, True)
    aioh = AsyncioHelper(loop, mqtt_client)
    mqtt_client.connect_with_retry(option.broker_address, port, option.broker_keepalive)

    # Running as PID 1 in a container, Python ignores SIGTERM unless a handler
    # is installed, so a stop used to end in SIGKILL. Shut down cleanly instead.
    shutdown_future = loop.create_future()

    def request_shutdown(sig_name):
        if not shutdown_future.done():
            logger.info(f"Received {sig_name}, shutting down")
            shutdown_future.set_result(sig_name)

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, request_shutdown, sig.name)

    await asyncio.wait([connection_lost_future, shutdown_future],
                       return_when=asyncio.FIRST_COMPLETED)

    if shutdown_future.done():
        if not protocol.link_up:
            logger.warning(
                "Shutting down while the C-Bus link is down: if the USB-serial "
                "device has stopped responding, closing the port may hang")
        mqtt_client.stop(protocol)
        transport.close()  # connection_lost stops the link monitor and queue
        await sleep(0.5)  # Let the offline status and serial close flush
        logger.info("Shutdown complete")
    else:
        logger.error("Connection to C-Bus lost, exiting")


def main():
    # work-around asyncio vs. setuptools console_scripts
    run(_main())


if __name__ == '__main__':
    main()
