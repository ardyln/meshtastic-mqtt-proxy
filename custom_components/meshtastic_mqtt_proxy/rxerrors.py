# SPDX-License-Identifier: GPL-3.0-or-later
"""Why the radio threw away packets it started to receive.

The firmware counts these as num_packets_rx_bad in LocalStats but says why only
in its debug log (RadioLibInterface::handleReceiveInterrupt). With the radio's
security.debug_log_api_enabled on, those log lines come over the API connection
as FromRadio.log_record, and the meshtastic library republishes each one on the
pypubsub topic "meshtastic.log.line". This module reads the rx-error lines there.

Formats seen in firmware (the "maybe" fields come from a damaged frame, so they
are guesses: right often enough to point at a sender, never proof):
  <= 2.7.19  Ignore received packet due to error=-7 (maybe to=0x.., from=0x.., flags=0x..)
  2.7.20+    Ignore received packet due to error=-7 (maybe id=0x.. fr=0x.. to=0x.. flags=0x..
             rxSNR=-12.5 rxRSSI=-120 nextHop=0x.. relay=0x..)
  later      Ignore rx packet, error=-7 (maybe id=... same fields)
  all        Ignore received packet too short
  later      Ignore rx packet, bad length N
  later      Drop rx packet, N bytes: a TX payload was staged over its buffer while it arrived
"""

from __future__ import annotations

import re
from typing import Any

LOG_LINE_TOPIC = "meshtastic.log.line"

# RadioLib TypeDef.h: the codes a receive can end with.
RADIOLIB_ERRORS = {
    -1: "unknown",
    -4: "packet_too_long",
    -6: "rx_timeout",
    -7: "crc_mismatch",
    -24: "lora_header_damaged",
}

_ERROR = re.compile(r"Ignore (?:received packet due to|rx packet,) error=(-?\d+)")
_TOO_SHORT = re.compile(r"Ignore received packet too short")
_BAD_LENGTH = re.compile(r"Ignore rx packet, bad length (\d+)")
_TX_OVERLAP = re.compile(r"Drop rx packet, (\d+) bytes: a TX payload was staged")
_FIELD = re.compile(r"\b(id|fr|from|to|flags|nextHop|relay|rxSNR|rxRSSI)=(-?[0-9a-fA-Fx.]+)")


def _node(value: str) -> str | None:
    """'0x67d833d7' -> '!67d833d7'; relay/nextHop are one byte and stay as they are."""
    try:
        num = int(value, 16)
    except ValueError:
        return None
    if num == 0:
        return None
    return f"!{num:08x}" if num > 0xFF else f"0x{num:02x}"


# firmware RadioInterface.h PacketHeader.flags
_HOP_LIMIT_MASK = 0x07
_WANT_ACK_MASK = 0x08
_VIA_MQTT_MASK = 0x10
_HOP_START_SHIFT = 5


def _flags(value: str) -> dict[str, Any]:
    """Unpack the header flags byte: hop limit and start, so how many relays the packet had passed."""
    try:
        f = int(value, 16) & 0xFF
    except ValueError:
        return {}
    limit, start = f & _HOP_LIMIT_MASK, f >> _HOP_START_SHIFT
    rec: dict[str, Any] = {"maybe_flags": f"0x{f:02x}", "maybe_hop_limit": limit, "maybe_hop_start": start,
                           "maybe_want_ack": bool(f & _WANT_ACK_MASK), "maybe_via_mqtt": bool(f & _VIA_MQTT_MASK)}
    if start >= limit:  # hop_start 0 = firmware older than 2.3, hops unknown; start < limit = damaged
        rec["maybe_hops"] = start - limit
    return rec


def parse_rx_error(line: str) -> dict[str, Any] | None:
    """Return what a firmware rx-error log line says, or None for any other line."""
    m = _ERROR.search(line)
    if m:
        code = int(m.group(1))
        rec: dict[str, Any] = {"reason": RADIOLIB_ERRORS.get(code, f"radiolib_{code}"), "error": code}
        for key, value in _FIELD.findall(line[m.end():]):
            key = "from" if key == "fr" else key
            if key == "rxSNR":
                rec["snr"] = float(value)
            elif key == "rxRSSI":
                rec["rssi"] = int(value)
            elif key in ("from", "to", "relay", "nextHop"):
                node = _node(value)
                if node:
                    rec[f"maybe_{key}"] = node
            elif key == "id":
                try:
                    pid = int(value, 16)
                except ValueError:
                    continue
                if pid:  # the packet id: the same packet on the broker (other gateways) has it too
                    rec["maybe_id"] = f"0x{pid:08x}"
            elif key == "flags":
                rec.update(_flags(value))
        return rec
    if _TOO_SHORT.search(line):
        return {"reason": "too_short"}
    m = _BAD_LENGTH.search(line)
    if m:
        return {"reason": "bad_length", "length": int(m.group(1))}
    m = _TX_OVERLAP.search(line)
    if m:
        return {"reason": "tx_overlap", "length": int(m.group(1))}
    return None


class RxErrorWatch:
    """Counts rx errors from the radio's log lines and hands each one to a callback.

    Runs in the meshtastic library's reader thread; on_error must be thread-safe.
    Reads log lines only, sends nothing to the radio.
    """

    KEEP = 10  # most recent errors kept for the sensor

    def __init__(self, on_error=None) -> None:
        self._on_error = on_error
        self.log_lines = 0          # any log line: shows the radio's debug log is reaching us
        self.counts: dict[str, int] = {}
        self.recent: list[dict[str, Any]] = []

    def start(self) -> None:
        from pubsub import pub

        pub.subscribe(self._on_line, LOG_LINE_TOPIC)

    def stop(self) -> None:
        from pubsub import pub

        try:
            pub.unsubscribe(self._on_line, LOG_LINE_TOPIC)
        except Exception:  # noqa: BLE001
            pass

    def _on_line(self, line, interface=None) -> None:
        self.log_lines += 1
        rec = parse_rx_error(str(line))
        if rec is None:
            return
        from datetime import datetime, timezone

        rec["time"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        self.counts[rec["reason"]] = self.counts.get(rec["reason"], 0) + 1
        self.recent = ([rec] + self.recent)[: self.KEEP]
        if self._on_error:
            self._on_error(rec)
