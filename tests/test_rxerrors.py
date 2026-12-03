# SPDX-License-Identifier: GPL-3.0-or-later
"""rx-error log parsing, with lines in each firmware's format, delivered the way the library does."""
import sys
sys.path.insert(0, sys.argv[1])
import rxerrors as X
from pubsub import pub

P = X.parse_rx_error
# <= 2.7.19
r = P("Ignore received packet due to error=-7 (maybe to=0xffffffff, from=0x9e9df6b8, flags=0x63)")
assert r == {"reason": "crc_mismatch", "error": -7, "maybe_to": "!ffffffff", "maybe_from": "!9e9df6b8",
             "maybe_flags": "0x63", "maybe_hop_limit": 3, "maybe_hop_start": 3, "maybe_want_ack": False,
             "maybe_via_mqtt": False, "maybe_hops": 0}, r
# 2.7.20 .. 2.7.26
r = P("Ignore received packet due to error=-24 (maybe id=0x1a2b3c4d fr=0x65dc2634 to=0xffffffff flags=0x0b "
      "rxSNR=-17.25 rxRSSI=-124 nextHop=0x0 relay=0x34)")
assert r == {"reason": "lora_header_damaged", "error": -24, "maybe_id": "0x1a2b3c4d", "maybe_from": "!65dc2634",
             "maybe_to": "!ffffffff", "maybe_flags": "0x0b", "maybe_hop_limit": 3, "maybe_hop_start": 0,
             "maybe_want_ack": True, "maybe_via_mqtt": False, "snr": -17.25, "rssi": -124, "maybe_relay": "0x34"}, r
# current master
r = P("Ignore rx packet, error=-7 (maybe id=0x00000001 fr=0x00000000 to=0x67d833d7 flags=0x03 rxSNR=4 rxRSSI=-60 "
      "nextHop=0xd7 relay=0x0)")
assert r == {"reason": "crc_mismatch", "error": -7, "maybe_id": "0x00000001", "maybe_to": "!67d833d7",
             "maybe_flags": "0x03", "maybe_hop_limit": 3, "maybe_hop_start": 0, "maybe_want_ack": False,
             "maybe_via_mqtt": False, "snr": 4.0, "rssi": -60, "maybe_nextHop": "0xd7"}, r
# a packet relayed once: hop_start 3, hop_limit 2, via MQTT flag set
r = P("Ignore rx packet, error=-7 (maybe id=0xdeadbeef fr=0x1f837ee6 to=0xffffffff flags=0x72 rxSNR=-12 "
      "rxRSSI=-110 nextHop=0x0 relay=0x38)")
assert (r["maybe_hops"], r["maybe_via_mqtt"], r["maybe_relay"], r["maybe_id"]) == (1, True, "0x38", "0xdeadbeef"), r
assert P("Ignore received packet due to error=-99 (maybe to=0x0, from=0x0, flags=0x0)")["reason"] == "radiolib_-99"
assert P("Ignore received packet too short") == {"reason": "too_short"}
assert P("Ignore rx packet, bad length 512") == {"reason": "bad_length", "length": 512}
assert P("Drop rx packet, 40 bytes: a TX payload was staged over its buffer while it arrived") == {"reason": "tx_overlap", "length": 40}
for other in ("Received routing from=0x9e9df6b8", "Lora RX (id=0x1 fr=0x2 rxSNR=5)", "", "error=-7"):
    assert P(other) is None, other
print("parse ok")

got = []
w = X.RxErrorWatch(got.append); w.start()
lines = ["Telemetry: battery 101", "Ignore received packet due to error=-7 (maybe to=0xffffffff, from=0x1, flags=0x0)",
         "Ignore received packet too short", "Ignore received packet due to error=-7 (maybe to=0x0, from=0x0, flags=0x0)"]
for line in lines:
    pub.sendMessage(X.LOG_LINE_TOPIC, line=line, interface=object())   # MeshInterface._handleLogLine
assert w.log_lines == 4 and w.counts == {"crc_mismatch": 2, "too_short": 1} and len(got) == 3
assert w.recent[0]["reason"] == "crc_mismatch" and "time" in w.recent[0]
for _ in range(20):
    pub.sendMessage(X.LOG_LINE_TOPIC, line=lines[2], interface=None)
assert len(w.recent) == w.KEEP
w.stop()
pub.sendMessage(X.LOG_LINE_TOPIC, line=lines[1], interface=None)
assert w.log_lines == 24, "stopped watch hears nothing"
print("watch ok")
