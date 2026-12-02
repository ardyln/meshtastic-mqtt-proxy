# SPDX-License-Identifier: GPL-3.0-or-later
"""Status sensor for the Meshtastic MQTT client proxy."""

from __future__ import annotations

from datetime import timedelta

from homeassistant.components.sensor import SensorDeviceClass, SensorEntity, SensorStateClass
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.entity_platform import AddEntitiesCallback

RX_ERROR_SIGNAL = "meshtastic_mqtt_proxy_rx_error"

SCAN_INTERVAL = timedelta(seconds=30)
STATES = ["waiting_for_radio", "connecting", "connected", "reconnecting", "proxy_off_on_radio", "error", "stopped"]


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback) -> None:
    entities: list[SensorEntity] = [ProxyStatusSensor(entry)]
    if entry.runtime_data.rx_watch is not None:
        entities.append(RxErrorSensor(entry))
    async_add_entities(entities)


class ProxyStatusSensor(SensorEntity):
    """Relay state, with traffic counters as attributes (read from the relay, no I/O)."""

    _attr_has_entity_name = True
    _attr_name = "Meshtastic MQTT proxy"
    _attr_icon = "mdi:transit-connection-variant"
    _attr_device_class = SensorDeviceClass.ENUM
    _attr_options = STATES

    def __init__(self, entry: ConfigEntry) -> None:
        self._relay = entry.runtime_data.relay
        self._attr_unique_id = f"{entry.entry_id}_status"

    @property
    def native_value(self) -> str:
        return self._relay.status

    @property
    def extra_state_attributes(self) -> dict:
        r = self._relay
        return {
            "broker": r.broker,
            "subscriptions": r.topics,
            "uplinks": r.uplinks,
            "downlinks": r.downlinks,
            "dropped_echoes": r.dropped_echoes,
            "names_learned": r.names_learned,
            "last_time_sync": r.last_time_sync,
            "last_error": r.last_error,
        }


class RxErrorSensor(SensorEntity):
    """Packets the radio threw away, counted from its debug log (option "rx_errors").

    Needs the radio's Security setting "debug log" (debug_log_api_enabled) on;
    debug_log_arriving stays false until it is. Counts restart with Home Assistant.
    Pushed on each error, polled for debug_log_arriving; unchanged polls record nothing.
    """

    _attr_has_entity_name = True
    _attr_name = "Meshtastic radio rx errors"
    _attr_icon = "mdi:access-point-remove"
    _attr_state_class = SensorStateClass.TOTAL_INCREASING
    _attr_native_unit_of_measurement = "packets"

    def __init__(self, entry: ConfigEntry) -> None:
        self._watch = entry.runtime_data.rx_watch
        self._attr_unique_id = f"{entry.entry_id}_rx_errors"

    async def async_added_to_hass(self) -> None:
        self.async_on_remove(async_dispatcher_connect(self.hass, RX_ERROR_SIGNAL, self.async_write_ha_state))

    @property
    def native_value(self) -> int:
        return sum(self._watch.counts.values())

    @property
    def extra_state_attributes(self) -> dict:
        w = self._watch
        return {"by_reason": dict(w.counts), "recent": list(w.recent), "debug_log_arriving": w.log_lines > 0}
