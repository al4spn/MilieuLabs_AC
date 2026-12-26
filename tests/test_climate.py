"""Climate state and commands."""
import copy
from datetime import timedelta

import pytest
from homeassistant.core import State
from homeassistant.exceptions import HomeAssistantError
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import (
    async_capture_events,
    async_fire_time_changed,
    mock_restore_cache,
)

from .conftest import INITIAL_STATE


def _main(hass):
    return next(s for s in hass.states.async_all("climate") if "user_mode" in s.attributes)


def _zone(hass):
    return next(s for s in hass.states.async_all("climate") if "zone_id" in s.attributes)


async def _call(hass, service, state, **data):
    await hass.services.async_call(
        "climate", service, {"entity_id": state.entity_id, **data}, blocking=True
    )


async def _update(hass, aws, reported):
    aws.update(reported)
    await hass.async_block_till_done()


async def test_remote_started_cooling(hass, aws, loaded):
    assert _main(hass).state == "off"
    assert _main(hass).attributes["hvac_action"] == "off"

    await _update(hass, aws, {"temperatureControlStatus": "ACTIVELY_COOLING"})
    await _update(hass, aws, {"live": {"on": True}})
    assert _main(hass).state == "cool"
    assert _main(hass).attributes["hvac_action"] == "cooling"
    assert _main(hass).attributes["temperature"] == 24

    await _update(hass, aws, {"live": {"mode": 3}})
    assert _main(hass).state == "cool", "partial live update lost live.on"

    await _call(hass, "set_temperature", _main(hass), temperature=21)
    assert aws.commands[-1] == {"user": {"userSetCoolSetPoint_dC": 210}}

    await _update(hass, aws, {"live": {"on": False}})
    assert _main(hass).state == "off"
    assert _main(hass).attributes["last_active_mode"] == "cool"


async def test_off_does_not_bounce_back(hass, aws, loaded):
    await _update(
        hass, aws, {"live": {"on": True}, "temperatureControlStatus": "ACTIVELY_COOLING"}
    )
    await _call(hass, "turn_off", _main(hass))
    await _update(hass, aws, {"live": {"mode": 3}})
    assert _main(hass).state == "off"

    loaded._off_since -= 61
    await _update(hass, aws, {"live": {"mode": 3}})
    assert _main(hass).state == "cool", "a unit that ignores OFF must show as running"


async def test_outside_off_does_not_show_as_cooling(hass, aws, loaded):
    await _call(hass, "set_hvac_mode", _main(hass), hvac_mode="heat")
    await _update(
        hass, aws, {"live": {"on": True}, "temperatureControlStatus": "ACTIVELY_COOLING"}
    )
    await _update(hass, aws, {"user": {"userMode": "USER_OFF"}})
    assert _main(hass).state == "off"
    assert _main(hass).attributes["last_active_mode"] == "heat"

    loaded._off_since -= 61
    await _update(hass, aws, {"live": {"mode": 3}})
    assert _main(hass).state == "cool", "a unit that keeps running must show as running"


async def test_late_report_does_not_undo_newer_command(hass, aws, loaded):
    await _call(hass, "set_hvac_mode", _main(hass), hvac_mode="heat")
    await _call(hass, "turn_off", _main(hass))
    await _update(
        hass,
        aws,
        {
            "user": {"userMode": "USER_HEATING"},
            "Zone": {"heads": {"HEAD_1": {"userMode": "USER_HEATING"}}},
        },
    )
    assert _main(hass).state == "off"
    assert loaded.heads_data["HEAD_1"]["userMode"] == "USER_OFF"
    await _update(hass, aws, {"user": {"userMode": "USER_OFF"}})
    assert _main(hass).state == "off"


async def test_rapid_setpoint_changes_do_not_jump_back(hass, aws, loaded):
    await _call(hass, "set_hvac_mode", _main(hass), hvac_mode="cool")
    for temperature in (22, 23, 24.5):
        await _call(hass, "set_temperature", _main(hass), temperature=temperature)
    await _update(hass, aws, {"user": {"userSetCoolSetPoint_dC": 220, "vane": "x"}})
    assert _main(hass).attributes["temperature"] == 24.5
    assert loaded.user_data["vane"] == "x", "unrelated fields must still apply"


async def test_outside_change_right_after_command_is_shown(hass, aws, loaded):
    await _call(hass, "set_hvac_mode", _main(hass), hvac_mode="heat")
    await _update(hass, aws, {"user": {"userMode": "USER_OFF"}})
    assert _main(hass).state == "off"


async def test_late_report_is_rechecked(hass, aws, loaded):
    """If someone really did change it back, HA catches up."""
    await _call(hass, "set_hvac_mode", _main(hass), hvac_mode="heat")
    await _call(hass, "turn_off", _main(hass))
    await _update(hass, aws, {"user": {"userMode": "USER_HEATING"}})
    assert _main(hass).state == "off"

    for commands in loaded._recent_commands.values():
        commands[:] = [(sent - 11, value) for sent, value in commands]
    aws.published.clear()
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=11))
    await hass.async_block_till_done()
    assert "publish_get_shadow" in [name for name, _ in aws.published]
    aws.full_state({"user": {"userMode": "USER_HEATING"}})
    await hass.async_block_till_done()
    assert _main(hass).state == "heat"


async def test_mode_change_is_one_message(hass, aws, loaded):
    await _call(hass, "set_hvac_mode", _main(hass), hvac_mode="heat")
    assert aws.commands == [
        {
            "user": {"userMode": "USER_HEATING"},
            "Zone": {"heads": {"HEAD_1": {"userMode": "USER_HEATING"}}},
        }
    ]


async def test_hvac_action(hass, aws, loaded):
    await _call(hass, "set_hvac_mode", _main(hass), hvac_mode="heat")
    assert _main(hass).attributes["hvac_action"] == "idle"
    await _update(
        hass, aws, {"live": {"on": True}, "temperatureControlStatus": "ACTIVELY_HEATING"}
    )
    assert _main(hass).attributes["hvac_action"] == "heating"
    await _update(hass, aws, {"temperatureControlStatus": "IDLE"})
    assert _main(hass).attributes["hvac_action"] == "idle"
    await _call(hass, "set_hvac_mode", _main(hass), hvac_mode="fan_only")
    assert _main(hass).attributes["hvac_action"] == "fan"


async def test_set_temperature_with_mode(hass, aws, loaded):
    # HA rejects a single temperature while the current mode uses a range
    await _call(hass, "set_hvac_mode", _main(hass), hvac_mode="cool")
    await _call(hass, "set_temperature", _main(hass), hvac_mode="heat", temperature=20.5)
    assert aws.commands[1]["user"] == {"userMode": "USER_HEATING"}
    assert aws.commands[2] == {"user": {"userSetHeatSetPoint_dC": 205}}
    assert _main(hass).state == "heat"
    assert _main(hass).attributes["temperature"] == 20.5


async def test_turn_on_and_toggle_restore_last_mode(hass, aws, loaded):
    await _call(hass, "set_hvac_mode", _main(hass), hvac_mode="dry")
    await _call(hass, "turn_off", _main(hass))
    await _call(hass, "turn_on", _main(hass))
    assert _main(hass).state == "dry"
    await _call(hass, "toggle", _main(hass))
    assert _main(hass).state == "off"
    await _call(hass, "toggle", _main(hass))
    assert _main(hass).state == "dry"


async def test_last_mode_survives_restart(hass, aws, loaded, entry):
    entity_id = _main(hass).entity_id
    assert await hass.config_entries.async_unload(entry.entry_id)
    mock_restore_cache(hass, [State(entity_id, "off", {"last_active_mode": "cool"})])
    await hass.config_entries.async_setup(entry.entry_id)
    aws.full_state(copy.deepcopy(INITIAL_STATE))
    await hass.async_block_till_done()
    await _call(hass, "turn_on", _main(hass))
    assert _main(hass).state == "cool"


async def test_refresh_does_not_flash_stale_state(hass, aws, loaded):
    await _call(hass, "set_hvac_mode", _main(hass), hvac_mode="cool")
    events = async_capture_events(hass, "state_changed")
    aws.full_state(copy.deepcopy(INITIAL_STATE), {"user": {"userMode": "USER_COOLING"}})
    await hass.async_block_till_done()
    main_id = _main(hass).entity_id
    states = [e.data["new_state"].state for e in events if e.data["entity_id"] == main_id]
    assert "off" not in states
    assert _main(hass).state == "cool"


async def test_zone_commands(hass, aws, loaded):
    await _call(hass, "set_temperature", _zone(hass), target_temp_low=20, target_temp_high=26)
    assert aws.commands == [
        {
            "Zone": {
                "zones": {
                    "ZONE_1": {
                        "autoRangeStartSetPoint_dC": 200,
                        "autoRangeEndSetPoint_dC": 260,
                    }
                }
            }
        }
    ]
    await _call(hass, "toggle", _zone(hass))
    assert _zone(hass).state == "off"
    await _call(hass, "turn_on", _zone(hass))
    assert _zone(hass).state == "auto"


async def test_zone_setpoint_number(hass, aws, loaded):
    number = next(s for s in hass.states.async_all("number") if "cool" in s.entity_id)
    await hass.services.async_call(
        "number", "set_value", {"entity_id": number.entity_id, "value": 22.5}, blocking=True
    )
    assert aws.commands[-1] == {
        "Zone": {"zones": {"ZONE_1": {"userSetCoolSetPoint_dC": 225}}}
    }
    assert hass.states.get(number.entity_id).state == "22.5"


async def test_command_while_disconnected_fails(hass, aws, loaded):
    loaded._shadow_client = None
    with pytest.raises(HomeAssistantError, match="Not connected"):
        await _call(hass, "turn_on", _main(hass))
    assert _main(hass).state == "off"


async def test_offline_unit_is_unavailable(hass, aws, loaded):
    entity_id = _main(hass).entity_id
    await _update(hass, aws, {"online": False})
    assert hass.states.get(entity_id).state == "unavailable"
