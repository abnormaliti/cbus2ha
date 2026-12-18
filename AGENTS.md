# AGENTS.md — agent instructions for `cbus2ha`

Instructions for any coding agent working in this repository. `CLAUDE.md` imports this file.

**This repository is public.** Never add personal or deployment-identifying information: no names, email addresses, hostnames, internal IP addresses or domains, physical addresses, details about the premises or the people who live there, or links to private systems. This applies to files, commit messages, branch names and pull requests. Deployment-specific instructions are deliberately kept out of this repo. If your environment provides them, follow them as well.

## What this repo is

A fork of `cmqttd` from [micolous/cbus](https://github.com/micolous/cbus) (via `wazza-aus/cbus2ha`): a bridge between a Clipsal C-Bus lighting network and Home Assistant over MQTT. It is packaged as a Home Assistant add-on and can also run as a standalone Docker container. Downtime or a crash at startup leaves the lights uncontrollable from Home Assistant, so favour reliability over features.

- The bridge daemon is in `cbus/daemon/` (`cmqttd.py`, `flow.py`), the protocol library in `cbus/protocol/`, and the tests in `tests/`.
- `docker/Dockerfile` builds the standalone container image.
- The root `Dockerfile`, `config.yaml`, `build.yaml`, `run.sh` and `repository.yaml` are the Home Assistant add-on packaging. `run.sh` turns `/data/options.json` into `cmqttd` arguments, and both images use it.
- `master` is the release branch: deployments build from it. Work on a branch, and get the maintainer's agreement before anything lands on `master`.

## Stable interfaces

Monitoring and deployment tooling outside this repo parses these. Don't rename or reword them. If a change is unavoidable, call it out clearly so the consumers can be updated first.

- Log lines: `Command confirmed: GA …`, `Link probe unanswered`, `C-Bus link DOWN`, `C-Bus link recovered`, `Re-initialising PCI`, `Not re-initialising the PCI`, and `<N> bytes waiting to be sent to the PCI`.
- The availability topic `homeassistant/binary_sensor/cbus_cmqttd/state` (`online`/`offline`).
- MQTT discovery topics and entity unique IDs. Renaming them orphans entities in Home Assistant and breaks automations.
- The `options.json` schema (`mqtt`, `cbus`, `ga.*`) in `config.yaml` and read by `run.sh`.

## Build and runtime rules

- **`docker/Dockerfile` is pinned to the `alpine:3.24` minor line.** `cmqttd` subclasses `paho.mqtt.Client` with the paho 1.x callback API, and Alpine 3.24 ships `py3-paho-mqtt` 1.6.1. Before moving to a newer Alpine release, check its `python3` and `py3-paho-mqtt` versions: paho 2.x crashes the bridge at startup.
- Keep the build-time smoke test in `docker/Dockerfile`. A build that fails leaves the running container in place.
- Runtime dependencies are pure Python (paho-mqtt, pyserial, pyserial-asyncio, six). Don't add native or heavy dependencies without a strong reason.
- Shut down cleanly and quickly on SIGTERM. A slow or hung close of the serial port to the C-Bus interface can upset the host's USB stack.
- `options.json` holds the MQTT password. Never log it, print it or commit a real one.

## Testing

- Unit tests: `python3 -m pytest tests`, in a virtualenv with `requirements.txt` and `requirements-tests.txt`. `tests/test_flow.py` and `tests/test_link_recovery.py` cover flow control and the link monitor.
- Never switch real lighting to test a change unless the maintainer explicitly approves that test. Prefer unit tests, logs and MQTT state reads.

## Commits and credit

- Commit messages: a sentence-case imperative summary of what changed for the bridge, for example `Re-initialise a rebooted or silent PCI without restarting`. Use a `docker:` prefix for image-only changes.
- The project is LGPL-3.0-or-later. Credit code or ideas adapted from other forks in `README.md` under "Ideas from Other Forks", with the source commit hashes.
