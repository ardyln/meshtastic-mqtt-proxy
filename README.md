# Meshtastic MQTT proxy for Home Assistant

Relays MQTT **both ways** for a Meshtastic radio that the
[Meshtastic UI](https://github.com/Daring-Designs/meshtastic-ui-ha) integration holds over USB serial.

## Why

Radios without their own network (nRF52 boards such as the ProMicro DIY) run MQTT in
*client proxy* mode (`module_config.mqtt.proxy_to_client_enabled = true`): the radio hands its
MQTT traffic to whatever client is connected and expects that client to talk to the broker in
both directions. The Meshtastic phone apps do this. Home Assistant integrations did not:

| | uplink (radio → broker) | downlink (broker → radio) |
|---|---|---|
| Meshtastic UI v1.1.2 / v1.2.0-rc.1 | no | no |
| broglep/homeassistant-meshtastic 0.6.1 | yes | **no** (never subscribes) |
| meshtastic Python library 2.7.x | provides hooks only | provides hooks only |

So while Home Assistant held the radio, nothing from the MQTT side of the mesh ever arrived.
Packets heard over LoRa did arrive, but most nodes in an MQTT-bridged mesh are only reachable
through the broker. Diagnosed 2026-11-04.

## How it works

It is a separate custom integration and does not change Meshtastic UI's code. For the relay it uses
two hooks the meshtastic Python library provides for client proxy implementations (python PR #790, merged
June 2025):

- **Uplink:** the library publishes every `FromRadio.mqttClientProxyMessage` on the pypubsub topic
  `meshtastic.mqttclientproxymessage` (with `proxymessage`, `interface`). The relay publishes it to
  the broker unchanged (QoS 1, `retained` as given).
- **Downlink:** the relay subscribes to the same topics the firmware would subscribe to if it had
  its own network (`MQTT::sendSubscriptions()` in firmware `src/mqtt/MQTT.cpp`):
  `<root>/2/e/<channel>/+` for each channel with downlink enabled, plus `<root>/2/e/PKI/+`. The
  channel name falls back to the modem preset name (`LongFast`, …) like `Channels::getName()`. Each
  message goes to the radio with `interface.sendMqttClientProxyMessage(topic, payload)`.
- Echoes of our own uplinks (`…/!<own node id>`) are dropped. The firmware would drop them anyway
  ("Ignore downlink message we originally sent").

The broker address, port (`host:port` in `address`), username, password, TLS flag and root topic are
read from the **radio's own MQTT module config** at runtime. Nothing is stored in Home Assistant,
and the credentials are never logged.

The relay polls Meshtastic UI every 15 s for its current interface
(`hass.data["meshtastic_ui"]["entries"][…]["connection"].interface`), so it follows reconnects.

### Names on a mesh that mixes licensed and unlicensed nodes

Since July 2025 (firmware `c3b2b474c`, in v2.7.15 but not v2.6.11) a radio drops any NODEINFO whose
`is_licensed` flag differs from its own: `NodeInfoModule.cpp` returns "handled", so the name is neither
saved nor passed to the client. The check works both ways. A licensed radio loses the names of
unlicensed nodes, and an unlicensed radio loses those of licensed nodes. Their other packets still
arrive, so these nodes show up as `Meshtastic 23f0` with hardware `UNSET`, the placeholder the Python
library creates in `_getOrCreateByNum()`. Meshtastic UI stores that placeholder as a real name, so its
own request for missing names never fires either.

The packets are still on the broker, so the relay reads them there:

- It looks at each downlink, including echoes of our own uplinks, because a NODEINFO the radio heard
  over LoRa may come back that way. It saves every name, but applies one right away only if the
  licensed flag differs from the radio's; the rest are left to the radio.
- It writes the name into the library's node table, as the library's own `_onNodeInfoReceive()` does,
  and publishes `meshtastic.node.updated`, so Meshtastic UI updates by its normal path. This also fixes
  the sender for nodes that showed as `unknown`.
- Names are saved in `.storage/meshtastic_mqtt_proxy.names`. A new interface starts with placeholders
  for every node the radio has no user record for, which also happens now and then to nodes with the
  same licensed flag. After a restart, saved names replace placeholders only, and are written directly
  to Meshtastic UI's node store (`bulk_update_nodes`), because the event would mark every node as heard
  just now.

Limits: only plaintext NODEINFO can be read, which is what a licensed radio's channel carries. A node's
name appears only after it announces itself once with the relay running, and the firmware default is
every 3 hours. Names come from unauthenticated broadcasts, as they do on the radio. The node id is
always derived from the sender, as in the firmware. The `names_learned` attribute on the sensor counts
the saved names.

## Install

1. Copy `custom_components/meshtastic_mqtt_proxy` to `/config/custom_components/` and restart.
2. Settings → Devices & services → Add integration → *Meshtastic MQTT proxy*. Nothing to fill in; the one option is described below.
3. The radio needs MQTT enabled with *proxy to client* on, and Meshtastic UI must be loaded and connected.

The sensor `sensor.meshtastic_mqtt_proxy` reports the state (`waiting_for_radio`, `connecting`,
`connected`, `reconnecting`, `proxy_off_on_radio`, `error`, `stopped`), with the attributes
`broker`, `subscriptions`, `uplinks`, `downlinks`, `dropped_echoes` and `last_error`.

### Radio clock

A radio without GPS or a hardware clock normally gets its time from a phone app. No Home Assistant
integration sends it, so such a radio takes the first time it trusts from the mesh after each boot.
It keeps that time until the next reboot, because mesh time at the same quality is not reapplied. A
neighbour with a wrong clock can therefore leave the radio wrong for as long as it runs. One way that
happens: `getTime()` in firmware `RTC.cpp` can only count 49.71 days since the clock was last set, so
a node left running longer without a new time falls back by that much, and goes on broadcasting it.

A wrong clock stamps nodes in Meshtastic UI with old "last seen" dates, so its 7-day retention drops
them at the next restart. It also puts wrong receive times on uplinks.

The relay calls `localNode.setTime()` when it picks up a radio and every 6 hours after that. This
is the `set_time_only` admin message the phone apps send: it goes to the local radio only, takes no
airtime, and counts as NTP quality, so it replaces mesh time at once. For a day after each one the
radio ignores mesh time. The clock is only as good as the Home Assistant host's. `last_time_sync` on
the sensor shows the last send. A failed send is logged as a warning and doesn't stop the relay.

### Why received packets were dropped (option, off by default)

LocalStats `num_packets_rx_bad` only counts the packets the radio threw away. The reason is written only to
its debug log (`RadioLibInterface::handleReceiveInterrupt`). With the option **Record why the radio drops
received packets** on (Settings → Devices & services → Meshtastic MQTT proxy → Configure), the integration
reads those lines and adds:

- `sensor.meshtastic_radio_rx_errors`: how many errors since Home Assistant started, with the attributes `by_reason`,
  `recent` (the last 10) and `debug_log_arriving` (whether any log line from the radio has arrived
  since Home Assistant started);
- the event `meshtastic_mqtt_proxy_rx_error` for each one.

Reasons: `crc_mismatch` (RadioLib -7: bits flipped on the way, from a signal too close to the noise, a collision or
interference), `lora_header_damaged` (-24), `too_short`, `bad_length` and `tx_overlap`. Other RadioLib codes appear as
`radiolib_<code>`. Firmware 2.7.20 and later also logs `snr` and `rssi`. Every firmware logs `maybe_from`,
`maybe_to` and the header flags, unpacked as `maybe_hop_start`, `maybe_hop_limit`, `maybe_hops` (relays passed so far),
`maybe_want_ack` and `maybe_via_mqtt`, plus the raw `maybe_flags`; later firmware adds `maybe_id`, `maybe_relay` and
`maybe_nextHop`. All are read from the damaged frame: often right, never proof. `maybe_id` is the most useful: when
another gateway uploaded the same packet to the broker, its copy carries the same id, intact.

The radio only sends its log over the API when its Security setting **Debug log** (`debug_log_api_enabled`)
is on. Meshtastic UI has that switch in its settings but does nothing with the lines. With the switch off,
`debug_log_arriving` stays false. The integration only reads the lines and never changes the radio's settings.

## Versions and failure points

- Tested with Home Assistant 2026.10.4 (Python 3.14), meshtastic 2.7.11, paho-mqtt 2.1.0,
  Meshtastic UI 1.1.2, and a NRF52_PROMICRO_DIY radio on the TA_Mesh broker.
- Needs `MeshInterface.sendMqttClientProxyMessage` (meshtastic ≥ 2.6.x). If it is missing, the sensor
  goes to `error` with a message saying so.
- It relies on Meshtastic UI exposing `connection.interface`. If a Meshtastic UI update renames that,
  the sensor stays at `waiting_for_radio` until the first uplink frame arrives. Uplink frames carry
  the interface too, so the relay still attaches then.
- Names use the library's private `_getOrCreateByNum()`, `nodes` and Meshtastic UI's `store` entry.
  If those change, the relay keeps working and names stop being learned (logged at debug level).
- One radio only: the first connected Meshtastic UI entry wins.
- If the phone app connects to the same radio over Bluetooth, it may also proxy. The firmware
  de-duplicates packets by ID.
- The MQTT client id is `!<node id>-ha`, so it doesn't kick a phone app that uses the bare node id.

## Test

`tests/test_relay.py` exercises topic derivation, uplink, downlink, echo dropping and the
"proxy off" case, name learning and time sync, with real meshtastic protobufs and a fake paho client. It makes no network
connections:

```
python -m venv venv && venv/bin/pip install meshtastic paho-mqtt
venv/bin/python -I tests/test_relay.py custom_components/meshtastic_mqtt_proxy
venv/bin/python -I tests/test_rxerrors.py custom_components/meshtastic_mqtt_proxy
```

`tests/test_rxerrors.py` parses rx-error lines in each firmware format and delivers them the way the library does.

## Verified on a live mesh (2026-11-04)

This setup is an nRF52840 radio on USB, with Home Assistant as the only client, on the TA_Mesh
community mesh (broker `mqtt.tamesh.org`).

- **Before the relay:** Meshtastic UI never stored a single received text message. Its received-packet
  counter stayed at 0 over 360 samples. The debug log showed the radio emitting
  `mqttClientProxyMessage` frames that nothing handled.
- **With the relay:** within 2.5 minutes there were 7 downlinks and 1 uplink, and nodes reachable only
  over MQTT started appearing in Meshtastic UI (80 → 83 known nodes, 3 → 6 active).
- **Round trip:** the command `/wx 34` was sent from Meshtastic UI on the primary channel. Two seconds
  later, a weather bot reachable only over MQTT (`via_mqtt: true`) replied with the Istanbul weather,
  and the reply arrived in Meshtastic UI. A plain `test` broadcast went out and came back from the
  broker as an echo, which was dropped.

## Things that look wrong but aren't the relay

These are Meshtastic UI 1.1.2 behaviours, noted here for whoever looks next:

- **Outgoing broadcasts show `failed (MAX_RETRANSMIT)`.** The radio marks a broadcast delivered only
  when it hears another radio repeat it over LoRa (the implicit ACK). With no LoRa neighbour repeating
  it, the status says failed even though the message went out over MQTT. The reply above came back
  despite that status.
- **Senders show as `unknown`, and a reply can be stored twice, once from `unknown`.** Each packet
  names its sender only by number (`from`). The meshtastic library's `_nodeNumToId()` returns `None`
  until it has a record for that node, and Meshtastic UI's `normalize_node_id()` turns `None` into
  `"unknown"` instead of falling back to `packet["from"]`. For the same reason, its received-packet
  counter skips these packets, and messages stored before the node became known keep `unknown`.
  Behind an MQTT client proxy this mostly hits nodes right after setup. See
  [Names](#names-on-a-mesh-that-mixes-licensed-and-unlicensed-nodes) for nodes whose name never arrives.
- **Stats report `channel_count: 0`** even when the radio has a primary channel.

## License

GPL-3.0-or-later. See `LICENSE`.
