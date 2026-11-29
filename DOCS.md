# CBus to Home Assistant

This Home Assistant add-on bridges a Clipsal CBus lighting system to Home Assistant via MQTT, enabling control and monitoring of CBus devices through the Home Assistant interface.

## Features

- **MQTT Bridge**: Connects C-Bus PCI/CNI to Home Assistant via MQTT
- **Lighting Control**: Full support for C-Bus lighting including on/off, dimming, and ramp (fade) functions
- **TCP or Serial**: Support for both network (CNI) and serial (PCI) connections
- **Auto-Discovery**: Automatic device discovery in Home Assistant via MQTT
- **Time Sync**: Optionally synchronize time with the C-Bus network
- **Customizable Labels**: Support for C-Bus Toolkit project files for friendly device names
- **Link Monitoring**: Detects a PCI/CNI that has stopped responding and marks all C-Bus entities unavailable
- **PCI Re-initialisation**: Sets up a PCI again after it reboots or goes silent, without restarting the add-on
- **Resilient MQTT**: Reconnects automatically after a broker restart, with no add-on restart needed

## Configuration

### Required Settings

#### MQTT Broker
The hostname or IP address of your MQTT broker. If using the Mosquitto add-on, use `core-mosquitto`.

**Example**: `core-mosquitto` or `192.168.1.100`

#### MQTT Username
Username for MQTT authentication. Leave blank if your broker doesn't require authentication.

#### MQTT Password
Password for MQTT authentication. Leave blank if your broker doesn't require authentication.

#### C-Bus Connection Type
Select how your C-Bus system is connected:
- **tcp**: For C-Bus CNI (network connection)
- **serial**: For C-Bus PCI (USB/serial connection)

#### C-Bus Connection String
Connection details for your C-Bus interface:
- **For TCP**: IP address and port (e.g., `192.168.1.50:10001`)
- **For Serial**: Device path (e.g., `/dev/ttyUSB0`)

### Optional Settings

#### MQTT Use TLS
Enable TLS/SSL encryption for MQTT connection. Default: `false`

**Note**: When enabled without custom certificates, Python's default CA store is used.

#### MQTT Port
Custom MQTT port. Set to `0` to use defaults:
- `1883` for non-TLS connections
- `8883` for TLS connections

#### C-Bus Time Sync
Interval (in seconds) to send time synchronization packets to the C-Bus network. Set to `0` to disable. Default: `300` (5 minutes)

#### C-Bus Link Check Interval
Seconds without a confirmation from the PCI/CNI before the add-on sends it a probe, a clock broadcast the PCI must confirm (or a lighting status request if time sync is disabled). Only a confirmation of something the add-on sent counts as an answer, not other traffic: wall switches can still be heard while the PCI has stopped taking commands. If 2 probes in a row go unanswered, the link is marked down: every C-Bus entity becomes unavailable and the `cbus2ha` connectivity sensor shows disconnected. Commands from Home Assistant are dropped while it is down, so they can't fire late. The next confirmation marks the link up again and refreshes all light states. While the link is down and nothing is waiting to be sent, the add-on re-sends the PCI initialisation (reset and interface options) when the link goes down and every 4 unanswered probes after that, about every 5 minutes with the default interval. When data is still waiting to be sent, it doesn't, because the USB/serial device isn't taking data. Set to `0` to disable. Default: `60`

#### Project File Path
Path to a C-Bus Toolkit project backup file (.cbz or .xml) for custom group address labels. If not specified, generic names like "C-Bus Light 001" will be used.

**Example**: `/config/cbus/project.cbz`

## Installation

1. Add this repository to your Home Assistant add-on store
2. Install the "C-Bus to Home Assistant (cbus2ha)" add-on
3. Configure the add-on with your MQTT and C-Bus settings
4. Start the add-on
5. Check the logs to ensure successful connection

## Usage

Once configured and running, the add-on will:

1. Connect to your MQTT broker
2. Connect to your C-Bus PCI/CNI
3. Publish device discovery messages to Home Assistant
4. Create light entities for all 256 possible C-Bus group addresses (0-255)

All C-Bus lights will appear in Home Assistant as:
- **Light entities**: For full control (on/off/brightness/transitions)
- **Binary sensor entities**: For simple on/off status

### Controlling Lights

**Turn On**:
```yaml
service: light.turn_on
target:
  entity_id: light.cbus_light_001
```

**Dim to 50%**:
```yaml
service: light.turn_on
data:
  brightness: 127
target:
  entity_id: light.cbus_light_001
```

**Fade to Full Over 10 Seconds**:
```yaml
service: light.turn_on
data:
  brightness: 255
  transition: 10
target:
  entity_id: light.cbus_light_001
```

**Fade Off Over 5 Seconds**:
```yaml
service: light.turn_off
data:
  transition: 5
target:
  entity_id: light.cbus_light_001
```

## Troubleshooting

### Add-on won't start
- Check the logs for error messages
- Verify MQTT broker is running and accessible
- Verify C-Bus connection details are correct

### Can't connect to C-Bus
- **TCP**: Ensure the CNI IP address and port are correct (usually port 10001)
- **Serial**: Ensure the device path is correct and the add-on has permission to access it

### No devices appear in Home Assistant
- Check that MQTT integration is configured in Home Assistant
- Verify MQTT credentials are correct
- Check add-on logs for connection errors

### Lights don't respond
- C-Bus network may be busy - commands may need to be rate-limited
- Check C-Bus physical network connections
- Verify group addresses exist on your C-Bus network

### All C-Bus entities are unavailable
- The link monitor has found the PCI/CNI silent. The log shows `C-Bus link DOWN`
- The add-on keeps running and recovers by itself as soon as the PCI answers again
- A PCI that reboots (for example after a power-cycle) loses its interface settings. The add-on initialises it again by itself: on the PCI's power-up notification, and every few minutes while the link is down (`Re-initialising PCI` in the log). There is no need to restart the add-on
- **Serial/USB**: Check that the USB device is still present. The `C-Bus link DOWN`, `Re-initialising PCI` and `Not re-initialising the PCI` lines report how many bytes are waiting to be sent to the PCI, how long ago the last byte arrived from it, how many "cannot accept data" replies it has sent, and the flow-control state. If bytes are waiting, the USB/serial device has stopped accepting data, and re-initialising won't help: reset or re-plug the USB device. If none are waiting, the PCI takes data but doesn't answer, so power-cycle the PCI
- **Serial/USB**: Avoid stopping or restarting the add-on while the link is down. Closing a USB-serial port whose device has stopped responding can hang, and on some USB host controllers it takes the controller down
- **TCP**: Check the CNI is reachable on the network

## Technical Details

- Based on libcbus (https://github.com/micolous/cbus)
- Uses MQTT JSON schema for Home Assistant integration
- Supports all 256 C-Bus lighting group addresses (0-255)
- Implements C-Bus lighting application protocol
- Time synchronization keeps C-Bus network clock accurate
- Bridge status (`online`/`offline`) is published, retained, on `homeassistant/binary_sensor/cbus_cmqttd/state`. It is the availability topic for every entity and the MQTT last will
- Changing a group's type (light, non-dimmable light, switch, binary sensor) or adding it to `ignore` removes the old entity from Home Assistant: discovery configs a group no longer uses are cleared on every connect
- Shuts down cleanly on SIGTERM (publishes `offline`, closes MQTT and the PCI connection)

## License

This add-on uses libcbus, which is licensed under the GNU Lesser General Public License v3.0 or later.






