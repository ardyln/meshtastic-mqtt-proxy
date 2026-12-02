# SPDX-License-Identifier: GPL-3.0-or-later
"""Config flow: a single instance; broker settings come from the radio, options are opt-in extras."""

from __future__ import annotations

import voluptuous as vol

from homeassistant.config_entries import ConfigEntry, ConfigFlow, OptionsFlow
from homeassistant.core import callback

DOMAIN = "meshtastic_mqtt_proxy"
CONF_RX_ERRORS = "rx_errors"


class MeshtasticMqttProxyFlow(ConfigFlow, domain=DOMAIN):
    VERSION = 1

    async def async_step_user(self, user_input=None):
        await self.async_set_unique_id(DOMAIN)
        self._abort_if_unique_id_configured()
        if user_input is None:
            return self.async_show_form(step_id="user")
        return self.async_create_entry(title="Meshtastic MQTT proxy", data={})

    @staticmethod
    @callback
    def async_get_options_flow(config_entry: ConfigEntry) -> OptionsFlow:
        return MeshtasticMqttProxyOptions()


class MeshtasticMqttProxyOptions(OptionsFlow):
    async def async_step_init(self, user_input=None):
        if user_input is not None:
            return self.async_create_entry(data=user_input)
        current = self.config_entry.options.get(CONF_RX_ERRORS, False)
        return self.async_show_form(
            step_id="init",
            data_schema=vol.Schema({vol.Required(CONF_RX_ERRORS, default=current): bool}),
        )
