# Dockerfile for cbus2ha
# This bridges C-Bus PCI/CNI to Home Assistant via MQTT

# Pinned to an Alpine minor line, not alpine:3. A rebuild re-pulls this tag,
# so 3.24 still picks up 3.24.x security fixes, but a new minor (which brings
# a new Python and new apk package versions, including paho-mqtt) is only
# taken by editing this line. Before bumping, check the target release's
# python3 and py3-paho-mqtt versions: cmqttd needs paho-mqtt 1.x.
FROM alpine:3.24

# Install required packages and Python dependencies
RUN apk add --no-cache \
    python3 \
    py3-pip \
    py3-setuptools \
    py3-cffi \
    py3-paho-mqtt \
    py3-six \
    py3-pyserial \
    tzdata \
    jq \
    bash

# Install Python packages that aren't in apk (using --break-system-packages for PEP 668)
RUN pip3 install --no-cache-dir --break-system-packages \
    pyserial-asyncio==0.6

# Copy the cbus library and addon files
COPY . /app
WORKDIR /app

# Install the cbus package. Newer Alpine Python no longer bundles setuptools
# and `setup.py install` is deprecated, so install with pip against the apk
# setuptools; --no-deps keeps the apk-provided dependencies.
RUN pip3 install --no-cache-dir --break-system-packages --no-deps \
    --no-build-isolation .

# Build-time smoke test. If the base or an apk package moves to something the
# bridge can't run on, the build fails here. A failed build leaves the running
# container in place, which is safer than replacing a working bridge with one
# that crash-loops (every restart opens and closes the C-Bus tty). cmqttd
# subclasses mqtt.Client with the 1.x callback API, so paho-mqtt 2.x is a
# hard failure, not a warning.
RUN python3 -c "import sys, paho.mqtt, serial, serial_asyncio, six, cbus.daemon.cmqttd; \
v = paho.mqtt.__version__; print('python', sys.version.split()[0], 'paho-mqtt', v); \
assert v.split('.')[0] == '1', 'cmqttd needs paho-mqtt 1.x, image has ' + v" \
 && jq --version && bash -c true

# Make run script executable
RUN chmod a+x /app/run.sh

# Set the entry point to the run script
CMD ["/app/run.sh"]
