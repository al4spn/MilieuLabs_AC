"""Climate platform for Milieu Labs AC zones."""
import logging
import uuid as _uuid

from homeassistant.components.climate import (
    ClimateEntity,
    ClimateEntityFeature,
    HVACAction,
    HVACMode,
)
from homeassistant.const import UnitOfTemperature
from homeassistant.core import callback
from homeassistant.helpers.update_coordinator import CoordinatorEntity
from homeassistant.helpers.entity import DeviceInfo
from homeassistant.helpers.restore_state import RestoreEntity

from .const import DOMAIN

_LOGGER = logging.getLogger(__name__)

ATTR_LAST_MODE = "last_active_mode"

# Setpoint fields, in deci-°C. Zones and the system-wide user block share them.
COOL_KEY       = "userSetCoolSetPoint_dC"      # USER_COOLING
HEAT_KEY       = "userSetHeatSetPoint_dC"      # USER_HEATING
DRY_KEY        = "userDrySetPoint_dC"          # USER_DRY
RANGE_COOL_KEY = "autoRangeStartSetPoint_dC"   # range mode (HEAT_COOL, AUTO)
RANGE_HEAT_KEY = "autoRangeEndSetPoint_dC"

# Shadow state values written to desired.Zone.zones.<id>.state
_SHADOW_STATE_ON = "ON"
_SHADOW_STATE_OFF = "OFF"

# Mapping: shadow userMode  ->  HA HVACMode
_USER_MODE_TO_HVAC = {
    "USER_OFF":            HVACMode.OFF,
    "USER_AUTO_HEAT_COOL": HVACMode.HEAT_COOL,
    "USER_COOLING":        HVACMode.COOL,
    "USER_HEATING":        HVACMode.HEAT,
    "USER_DRY":            HVACMode.DRY,
    "USER_FAN_ONLY":       HVACMode.FAN_ONLY,
    "AWAY":                HVACMode.AUTO,
}

# Reverse mapping: HA HVACMode  ->  shadow userMode
_HVAC_TO_USER_MODE = {v: k for k, v in _USER_MODE_TO_HVAC.items()}

_ALL_HVAC_MODES = list(_USER_MODE_TO_HVAC.values())

# Fan speed mappings: shadow value  ->  HA fan mode string
_FAN_MODE_TO_HA = {
    "FAN_SPEED_AUTO":   "auto",
    "FAN_SPEED_LOW":    "low",
    "FAN_SPEED_MID":    "medium",
    "FAN_SPEED_HIGH":   "high",
}
_HA_TO_FAN_MODE = {v: k for k, v in _FAN_MODE_TO_HA.items()}
_ALL_FAN_MODES = list(_FAN_MODE_TO_HA.values())


def _setpoint_fields(user_mode: str, kwargs: dict) -> dict:
    """Map climate.set_temperature arguments to shadow setpoint fields."""
    single_key = {"USER_HEATING": HEAT_KEY, "USER_DRY": DRY_KEY}.get(user_mode, COOL_KEY)
    values = {single_key: kwargs.get("temperature")}
    if values[single_key] is None:
        values = {
            RANGE_COOL_KEY: kwargs.get("target_temp_low"),
            RANGE_HEAT_KEY: kwargs.get("target_temp_high"),
        }
    return {key: round(float(val) * 10) for key, val in values.items() if val is not None}


async def async_setup_entry(hass, config_entry, async_add_entities) -> None:
    """Set up the main system climate entity and zone climate entities."""
    _LOGGER.debug("Setting up climate for entry: %s", config_entry.entry_id)
    coordinator = hass.data[DOMAIN][config_entry.entry_id]["coordinator"]

    # Register the callback so newly discovered zones get entities created
    coordinator._async_add_zone_climate_entities = async_add_entities

    # Always create the main system-level climate entity
    entities: list = [MilieuACMainClimate(coordinator)]

    # Create entities for any zones already known (e.g. MQTT arrived first)
    entities += [
        MilieuACZoneClimate(coordinator, zone_id)
        for zone_id in coordinator.zone_data
    ]

    async_add_entities(entities, True)


def _lvr_device_info(coordinator) -> DeviceInfo:
    """Device shared by the system and zone climate entities."""
    info: dict = {
        "identifiers": {(DOMAIN, coordinator.lvr_shadow_name)},
        "name": f"{coordinator.hub_name} AC",
        "manufacturer": "Milieu Labs",
        "model": "LVR",
    }
    if hub_device_id := coordinator.hub_device_id:
        info["via_device_id"] = hub_device_id
    return DeviceInfo(**info)


class MilieuACZoneClimate(CoordinatorEntity, ClimateEntity):
    """Climate entity for one AC zone.

    Exposes:
    - current_temperature      - live room temperature
    - hvac_mode                - OFF / HEAT_COOL (zone off / zone active)
    - target_temperature_low   - cool setpoint (autoRangeStartSetPoint_dC)
    - target_temperature_high  - heat setpoint (autoRangeEndSetPoint_dC)
    """

    _attr_native_temperature_unit = UnitOfTemperature.CELSIUS
    _attr_hvac_modes = [HVACMode.OFF, HVACMode.AUTO]
    _attr_target_temperature_step = 0.5
    _attr_min_temp = 16.0
    _attr_max_temp = 32.0
    _attr_has_entity_name = True

    def __init__(self, coordinator, zone_id: str) -> None:
        """Initialise the zone climate entity."""
        super().__init__(coordinator, context=f"climate_{zone_id}")
        self._zone_id = zone_id
        self._attr_unique_id = str(
            _uuid.uuid5(
                _uuid.NAMESPACE_DNS,
                f"{DOMAIN}_{coordinator.lvr_shadow_name}_climate_{zone_id}",
            )
        )
    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @property
    def device_info(self) -> DeviceInfo:
        return _lvr_device_info(self.coordinator)

    @property
    def _zone(self) -> dict:
        return self.coordinator.zone_data.get(self._zone_id, {})

    @property
    def _raw(self) -> dict:
        return self._zone.get("raw", {})

    @property
    def _system_mode(self) -> str:
        """Shortcut to the current system-wide userMode string."""
        return self.coordinator.system_user_mode

    @property
    def supported_features(self) -> ClimateEntityFeature:
        """Single target for HEAT/COOL/DRY; range for HEAT_COOL/AUTO; none for FAN_ONLY/OFF."""
        base = ClimateEntityFeature.TURN_ON | ClimateEntityFeature.TURN_OFF
        if self._system_mode in ("USER_HEATING", "USER_COOLING", "USER_DRY"):
            return base | ClimateEntityFeature.TARGET_TEMPERATURE
        if self._system_mode == "USER_FAN_ONLY":
            return base
        return base | ClimateEntityFeature.TARGET_TEMPERATURE_RANGE

    # ------------------------------------------------------------------
    # Identity
    # ------------------------------------------------------------------

    @property
    def name(self) -> str:
        return self._zone.get("name") or self._zone_id

    # ------------------------------------------------------------------
    # State
    # ------------------------------------------------------------------

    @property
    def available(self) -> bool:
        return (
            self._zone_id in self.coordinator.zone_data
            and self.coordinator.lvr_online
        )

    @property
    def native_current_temperature(self) -> float | None:
        return self._zone.get("temperature")

    @property
    def hvac_mode(self) -> HVACMode:
        """Return OFF when the zone is inactive, HEAT_COOL when active."""
        state = self._zone.get("zone_state", "")
        if isinstance(state, str) and state.upper() == "OFF":
            return HVACMode.OFF
        return HVACMode.AUTO

    @property
    def native_target_temperature(self) -> float | None:
        """Single setpoint used when system is in HEAT, COOL, or DRY mode."""
        mode = self._system_mode
        if mode == "USER_HEATING":
            val = self._raw.get(HEAT_KEY)
        elif mode == "USER_COOLING":
            val = self._raw.get(COOL_KEY)
        elif mode == "USER_DRY":
            val = self._raw.get(DRY_KEY)  # userDrySetPoint_dC
        else:
            return None  # range mode – HA uses low/high instead
        return round(val / 10.0, 1) if val is not None else None

    @property
    def native_target_temperature_low(self) -> float | None:
        """Cool setpoint for range (HEAT_COOL / AUTO) modes – uses autoRangeStartSetPoint_dC."""
        if self._system_mode in ("USER_HEATING", "USER_COOLING", "USER_DRY", "USER_FAN_ONLY", ""):
            return None
        val = self._raw.get(RANGE_COOL_KEY)
        return round(val / 10.0, 1) if val is not None else None

    @property
    def native_target_temperature_high(self) -> float | None:
        """Heat setpoint for range (HEAT_COOL / AUTO) modes – uses autoRangeEndSetPoint_dC."""
        if self._system_mode in ("USER_HEATING", "USER_COOLING", "USER_DRY", "USER_FAN_ONLY", ""):
            return None
        val = self._raw.get(RANGE_HEAT_KEY)
        return round(val / 10.0, 1) if val is not None else None

    @property
    def extra_state_attributes(self) -> dict:
        return {
            "zone_id": self._zone_id,
            "sensor_id": self._zone.get("sensor_id", ""),
            "zone_state": self._zone.get("zone_state", ""),
            "system_mode": self.coordinator.system_user_mode,
            "lvr_shadow_name": self.coordinator.lvr_shadow_name,
        }

    # ------------------------------------------------------------------
    # Actions
    # ------------------------------------------------------------------

    async def async_set_temperature(self, **kwargs) -> None:
        """Handle a setpoint change, optionally with a mode change."""
        if (hvac_mode := kwargs.get("hvac_mode")) is not None:
            await self.async_set_hvac_mode(hvac_mode)
        fields = _setpoint_fields(self._system_mode, kwargs)
        if not fields:
            return
        try:
            await self.coordinator.async_publish_zone(self._zone_id, fields)
        except Exception:
            self.async_write_ha_state()
            raise

    async def async_set_hvac_mode(self, hvac_mode: HVACMode) -> None:
        """Turn the zone on (HEAT_COOL) or off (OFF) via the shadow state field."""
        shadow_state = _SHADOW_STATE_OFF if hvac_mode == HVACMode.OFF else _SHADOW_STATE_ON
        _LOGGER.debug(
            "Setting zone %s hvac_mode=%s -> state=%s",
            self._zone_id, hvac_mode, shadow_state,
        )
        try:
            await self.coordinator.async_publish_zone(
                self._zone_id, {"state": shadow_state}
            )
        except Exception:
            self.async_write_ha_state()
            raise

    @callback
    def _handle_coordinator_update(self) -> None:
        self.async_write_ha_state()


class MilieuACMainClimate(CoordinatorEntity, ClimateEntity, RestoreEntity):
    """System-level climate entity driven by Zone.user settings.

    Represents the whole-system AC config ("My AC").  Exposes:
    - hvac_mode               – from user.userMode
    - fan_mode                – from user.userFanSpeed
    - target_temperature_low  – user.userSetCoolSetPoint_dC
    - target_temperature_high – user.userSetHeatSetPoint_dC
    - current_temperature     – main hub sensor (coordinator.data)
    """

    _attr_native_temperature_unit = UnitOfTemperature.CELSIUS
    _attr_hvac_modes = _ALL_HVAC_MODES
    _attr_target_temperature_step = 0.5
    _attr_min_temp = 16.0
    _attr_max_temp = 32.0
    _attr_has_entity_name = True

    def __init__(self, coordinator) -> None:
        """Initialise the main system climate entity."""
        super().__init__(coordinator)
        self._attr_unique_id = str(
            _uuid.uuid5(
                _uuid.NAMESPACE_DNS,
                f"{DOMAIN}_{coordinator.lvr_shadow_name}_main_climate",
            )
        )
        # The last non-OFF mode, however it was set, so turn_on can restore it
        self._last_hvac_mode: HVACMode = HVACMode.HEAT_COOL

    async def async_added_to_hass(self) -> None:
        """Restore the last active mode after a restart."""
        await super().async_added_to_hass()
        last_state = await self.async_get_last_state()
        last_mode = last_state.attributes.get(ATTR_LAST_MODE) if last_state else None
        if last_mode in _ALL_HVAC_MODES:
            self._last_hvac_mode = HVACMode(last_mode)
        self._remember_mode()

    def _remember_mode(self) -> None:
        if self.hvac_mode != HVACMode.OFF:
            self._last_hvac_mode = self.hvac_mode

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @property
    def device_info(self) -> DeviceInfo:
        return _lvr_device_info(self.coordinator)

    @property
    def _user(self) -> dict:
        return self.coordinator.user_data

    @property
    def _user_mode(self) -> str:
        return self.coordinator.system_user_mode

    @property
    def supported_features(self) -> ClimateEntityFeature:
        """Single target for HEAT/COOL/DRY; range for HEAT_COOL/AUTO; none for FAN_ONLY/OFF. Always includes FAN_MODE and TURN_ON/OFF."""
        base = ClimateEntityFeature.FAN_MODE | ClimateEntityFeature.TURN_ON | ClimateEntityFeature.TURN_OFF
        if self._user_mode in ("USER_HEATING", "USER_COOLING", "USER_DRY"):
            return base | ClimateEntityFeature.TARGET_TEMPERATURE
        if self._user_mode == "USER_FAN_ONLY":
            return base
        return base | ClimateEntityFeature.TARGET_TEMPERATURE_RANGE

    # ------------------------------------------------------------------
    # Identity
    # ------------------------------------------------------------------

    @property
    def name(self) -> str | None:
        """Inherit the device name.

        With _attr_has_entity_name set, returning None makes this the
        device's primary entity, so it reads as "Living Room AC" rather
        than "Living Room AC My AC" -- every LVR on the account is named
        "My AC", so the shadow name adds nothing.
        """
        return None

    # ------------------------------------------------------------------
    # State
    # ------------------------------------------------------------------

    @property
    def available(self) -> bool:
        # Available once the shadow has given us user_data, and only while
        # the LVR is actually reporting -- otherwise a dead in-wall unit
        # keeps publishing its last temperature as though it were current.
        return bool(self.coordinator.user_data) and self.coordinator.lvr_online

    @property
    def native_current_temperature(self) -> float | None:
        """Return the room temperature for this hub.

        ``coordinator.data`` is always empty -- this integration is push-only
        and _async_update_data returns {} -- so reading it here meant the
        entity never reported a temperature at all.
        """
        return self.coordinator.room_temperature

    @property
    def hvac_mode(self) -> HVACMode:
        return _USER_MODE_TO_HVAC.get(self._user_mode, HVACMode.OFF)

    @property
    def hvac_action(self) -> HVACAction | None:
        """What the unit is doing now, as opposed to the mode it is set to."""
        if self.hvac_mode == HVACMode.OFF:
            return HVACAction.OFF
        live = self.coordinator.lvr_reported.get("live")
        if not isinstance(live, dict) or "on" not in live:
            return None
        if not live["on"]:
            return HVACAction.IDLE
        if self.hvac_mode == HVACMode.FAN_ONLY:
            return HVACAction.FAN
        if self.hvac_mode == HVACMode.DRY:
            return HVACAction.DRYING
        return {
            "ACTIVELY_COOLING": HVACAction.COOLING,
            "ACTIVELY_HEATING": HVACAction.HEATING,
        }.get(self.coordinator.lvr_reported.get("temperatureControlStatus"), HVACAction.IDLE)

    @property
    def native_target_temperature(self) -> float | None:
        """Single setpoint for HEAT, COOL, or DRY modes."""
        mode = self._user_mode
        if mode == "USER_HEATING":
            val = self._user.get(HEAT_KEY)
        elif mode == "USER_COOLING":
            val = self._user.get(COOL_KEY)
        elif mode == "USER_DRY":
            val = self._user.get(DRY_KEY)
        else:
            return None  # range mode or no-temp mode
        return round(val / 10.0, 1) if val is not None else None

    @property
    def native_target_temperature_low(self) -> float | None:
        """Cool setpoint for range (HEAT_COOL / AUTO) modes – autoRangeStartSetPoint_dC."""
        if self._user_mode in ("USER_HEATING", "USER_COOLING", "USER_DRY", "USER_FAN_ONLY", ""):
            return None
        val = self._user.get(RANGE_COOL_KEY)
        return round(val / 10.0, 1) if val is not None else None

    @property
    def native_target_temperature_high(self) -> float | None:
        """Heat setpoint for range (HEAT_COOL / AUTO) modes – autoRangeEndSetPoint_dC."""
        if self._user_mode in ("USER_HEATING", "USER_COOLING", "USER_DRY", "USER_FAN_ONLY", ""):
            return None
        val = self._user.get(RANGE_HEAT_KEY)
        return round(val / 10.0, 1) if val is not None else None

    @property
    def fan_modes(self) -> list[str]:
        """Return fan modes allowed for the current HVAC mode from shadow capabilities."""
        shadow_mode = _HVAC_TO_USER_MODE.get(self.hvac_mode)
        if shadow_mode:
            cap = self.coordinator.capabilities_data.get(shadow_mode, {})
            shadow_fans = cap.get("fanModes", [])
            if shadow_fans:
                ha_modes = [_FAN_MODE_TO_HA[f] for f in shadow_fans if f in _FAN_MODE_TO_HA]
                if ha_modes:
                    return ha_modes
        return _ALL_FAN_MODES

    @property
    def fan_mode(self) -> str | None:
        raw = self._user.get("fanMode") or self._user.get("userFanSpeed", "")
        return _FAN_MODE_TO_HA.get(raw)

    @property
    def extra_state_attributes(self) -> dict:
        u = self._user
        return {
            ATTR_LAST_MODE:               self._last_hvac_mode,
            "user_mode":                  u.get("userMode", ""),
            "fan_mode_raw":               u.get("userFanSpeed") or u.get("fanMode", ""),
            "vane_position":              u.get("userVanePosition", ""),
            "away_mode_enabled":          u.get("awayModeEnabled"),
            "away_cooling_setpoint_c":    round(u["awaycoolingSetPoint_dC"] / 10.0, 1)
                                          if u.get("awaycoolingSetPoint_dC") is not None else None,
            "away_heating_setpoint_c":    round(u["awayheatingSetPoint_dC"] / 10.0, 1)
                                          if u.get("awayheatingSetPoint_dC") is not None else None,
            "standalone_mode_enabled":    u.get("standaloneModeEnabled"),
            "lockout_temp_enabled":       u.get("lockOutTemperatureEnabled"),
            "lvr_shadow_name":            self.coordinator.lvr_shadow_name,
        }

    # ------------------------------------------------------------------
    # Actions
    # ------------------------------------------------------------------

    async def async_set_hvac_mode(self, hvac_mode: HVACMode) -> None:
        """Publish userMode to Zone.user and all heads.

        If the current fan mode is not valid for the new HVAC mode, automatically
        switches to the first available fan mode for that mode.
        """
        user_mode = _HVAC_TO_USER_MODE.get(hvac_mode)
        if user_mode is None:
            _LOGGER.warning("No shadow userMode mapping for HVACMode %s", hvac_mode)
            return

        # Determine if current fan mode is valid for the new HVAC mode
        user_fields: dict = {"userMode": user_mode}
        cap = self.coordinator.capabilities_data.get(user_mode, {})
        allowed_shadow_fans = cap.get("fanModes", [])
        if allowed_shadow_fans:
            current_shadow_fan = (
                self.coordinator.user_data.get("userFanSpeed")
                or self.coordinator.user_data.get("fanMode", "")
            )
            if current_shadow_fan not in allowed_shadow_fans:
                new_shadow_fan = allowed_shadow_fans[0]
                user_fields["userFanSpeed"] = new_shadow_fan
                user_fields["fanMode"] = new_shadow_fan
                _LOGGER.debug(
                    "Fan mode '%s' not valid for %s; switching to '%s'",
                    current_shadow_fan, user_mode, new_shadow_fan,
                )

        try:
            await self.coordinator.async_publish_user_settings(user_fields)
        except Exception:
            self.async_write_ha_state()
            raise

    async def async_turn_on(self) -> None:
        """Turn on in the last active mode; toggle uses this too."""
        if self.hvac_mode == HVACMode.OFF:
            await self.async_set_hvac_mode(self._last_hvac_mode)

    async def async_set_fan_mode(self, fan_mode: str) -> None:
        """Publish userFanSpeed to Zone.user."""
        shadow_fan = _HA_TO_FAN_MODE.get(fan_mode)
        if shadow_fan is None:
            _LOGGER.warning("No shadow fan mapping for HA fan mode '%s'", fan_mode)
            return
        try:
            await self.coordinator.async_publish_user_settings(
                {"userFanSpeed": shadow_fan, "fanMode": shadow_fan}
            )
        except Exception:
            self.async_write_ha_state()
            raise

    async def async_set_temperature(self, **kwargs) -> None:
        """Publish setpoints, optionally with a mode change."""
        if (hvac_mode := kwargs.get("hvac_mode")) is not None:
            await self.async_set_hvac_mode(hvac_mode)
        fields = _setpoint_fields(self._user_mode, kwargs)
        if not fields:
            return
        try:
            await self.coordinator.async_publish_user_settings(fields)
        except Exception:
            self.async_write_ha_state()
            raise

    @callback
    def _handle_coordinator_update(self) -> None:
        self._remember_mode()
        self.async_write_ha_state()
