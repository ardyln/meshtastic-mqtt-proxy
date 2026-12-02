# SPDX-License-Identifier: GPL-3.0-or-later
"""Meshtastic MQTT client proxy: relays MQTT both ways for a USB radio in Meshtastic UI."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import timedelta
from importlib.metadata import PackageNotFoundError, version

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.helpers.event import async_track_time_interval
from homeassistant.helpers.storage import Store

from .relay import MqttProxyRelay
from .rxerrors import RxErrorWatch

_LOGGER = logging.getLogger(__name__)

DOMAIN = "meshtastic_mqtt_proxy"
SOURCE_DOMAIN = "meshtastic_ui"
PLATFORMS = [Platform.SENSOR]
POLL = timedelta(seconds=15)
NAMES_STORE_VERSION = 1
NAMES_SAVE_DELAY = 30  # seconds
TIME_SYNC = timedelta(hours=6)  # firmware trusts mesh time again after a day without one
CONF_RX_ERRORS = "rx_errors"
RX_ERROR_EVENT = f"{DOMAIN}_rx_error"
RX_ERROR_SIGNAL = f"{DOMAIN}_rx_error"


@dataclass
class ProxyData:
    relay: MqttProxyRelay
    rx_watch: RxErrorWatch | None = None  # only with the rx_errors option on


def _current_radio(hass: HomeAssistant):
    """The interface Meshtastic UI currently holds (first connected radio) and its node store."""
    entries = hass.data.get(SOURCE_DOMAIN, {}).get("entries", {})
    for entry_data in entries.values():
        connection = entry_data.get("connection") if isinstance(entry_data, dict) else None
        iface = getattr(connection, "interface", None)
        if iface is not None and getattr(iface, "myInfo", None) is not None:
            return iface, entry_data.get("store")
    return None, None


def _library_version() -> str:
    try:
        return version("meshtastic")
    except PackageNotFoundError:
        return "not installed"


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    lib = await hass.async_add_executor_job(_library_version)  # reads dist-info: blocking I/O
    _LOGGER.info("Meshtastic MQTT proxy starting (meshtastic library %s)", lib)

    names_store: Store[dict] = Store(hass, NAMES_STORE_VERSION, f"{DOMAIN}.names")

    def _save_names() -> None:
        hass.loop.call_soon_threadsafe(names_store.async_delay_save, relay.names_snapshot, NAMES_SAVE_DELAY)

    relay = MqttProxyRelay(await names_store.async_load(), _save_names)
    relay.start()

    async def _attach(iface, ui_store) -> None:
        await hass.async_add_executor_job(relay.attach, iface)
        names = relay.restore_names(iface)
        if names and ui_store is not None:
            # Not the node.updated event: that would mark every node as heard just now.
            ui_store.bulk_update_nodes(names)
        await hass.async_add_executor_job(relay.sync_time)

    @callback
    def _poll(_now=None) -> None:
        # Pick up the radio at startup and after Meshtastic UI reconnects
        # (each reconnect creates a new interface object).
        iface, ui_store = _current_radio(hass)
        if iface is not None and iface is not relay.interface:
            entry.async_create_background_task(hass, _attach(iface, ui_store), "meshtastic_mqtt_proxy attach")

    @callback
    def _sync_time(_now) -> None:
        hass.async_add_executor_job(relay.sync_time)

    entry.async_on_unload(async_track_time_interval(hass, _poll, POLL))
    entry.async_on_unload(async_track_time_interval(hass, _sync_time, TIME_SYNC))
    _poll()

    rx_watch = None
    if entry.options.get(CONF_RX_ERRORS, False):
        @callback
        def _rx_error(rec: dict) -> None:
            hass.bus.async_fire(RX_ERROR_EVENT, rec)
            async_dispatcher_send(hass, RX_ERROR_SIGNAL)

        # Called in the meshtastic reader thread.
        rx_watch = RxErrorWatch(lambda rec: hass.loop.call_soon_threadsafe(_rx_error, rec))
        rx_watch.start()
        entry.async_on_unload(rx_watch.stop)

    entry.runtime_data = ProxyData(relay, rx_watch)
    entry.async_on_unload(entry.add_update_listener(_options_updated))
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
    return True


async def _options_updated(hass: HomeAssistant, entry: ConfigEntry) -> None:
    await hass.config_entries.async_reload(entry.entry_id)


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if ok:
        await hass.async_add_executor_job(entry.runtime_data.relay.stop)
    return ok
