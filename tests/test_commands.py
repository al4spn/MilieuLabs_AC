"""Commands wait for the unit, which overwrites newer ones when it confirms."""
from datetime import timedelta

import pytest
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import async_fire_time_changed

from custom_components.milieulabs_ac.const import CONFIRM_TIMEOUT_S
from .test_climate import _call, _main, _update, _zone


def _mode(user_mode):
    return {
        "user": {"userMode": user_mode},
        "Zone": {"heads": {"HEAD_1": {"userMode": user_mode}}},
    }


COOL, HEAT, OFF = _mode("USER_COOLING"), _mode("USER_HEATING"), _mode("USER_OFF")


async def _request(hass, aws, desired):
    aws.request(desired)
    await hass.async_block_till_done()


async def _wait(hass, times=1):
    for count in range(1, times + 1):
        async_fire_time_changed(
            hass, dt_util.utcnow() + timedelta(seconds=(CONFIRM_TIMEOUT_S + 1) * count)
        )
        await hass.async_block_till_done()


async def _set(hass, mode):
    await _call(hass, "set_hvac_mode", _main(hass), hvac_mode=mode)


async def test_second_change_waits_for_the_first(hass, aws, loaded):
    await _set(hass, "cool")
    await _request(hass, aws, COOL)
    await _set(hass, "off")
    assert _main(hass).state == "off", "the screen must not wait"
    assert aws.commands == [COOL]

    await _update(hass, aws, {"user": COOL["user"]})
    assert aws.commands == [COOL], "the head is not confirmed yet"
    await _update(hass, aws, {"Zone": COOL["Zone"]})
    assert aws.commands == [COOL, OFF]
    assert _main(hass).state == "off"

    await _update(hass, aws, OFF)
    await _wait(hass, 3)
    assert aws.commands == [COOL, OFF]


async def test_only_the_latest_choice_is_sent(hass, aws, loaded):
    for mode in ("cool", "heat", "cool", "heat", "off"):
        await _set(hass, mode)
    await _update(hass, aws, COOL)
    assert aws.commands == [COOL, OFF]
    assert _main(hass).state == "off"


async def test_off_soon_after_remote_start_waits(hass, aws, loaded):
    await _request(hass, aws, {"user": COOL["user"]})
    assert _main(hass).state == "cool"
    await _set(hass, "off")
    assert aws.commands == []
    await _update(hass, aws, {"user": COOL["user"]})
    assert aws.commands == [OFF]
    await _update(hass, aws, {"Zone": COOL["Zone"]})
    assert _main(hass).state == "off"


async def test_unconfirmed_command_is_sent_once_more(hass, aws, loaded):
    await _set(hass, "cool")
    await _update(hass, aws, {"Zone": COOL["Zone"]})
    await _wait(hass)
    assert aws.commands == [COOL, {"user": COOL["user"]}]

    aws.published.clear()
    await _wait(hass, 3)
    assert aws.commands == []
    assert "publish_get_shadow" in [name for name, _ in aws.published]
    aws.full_state(OFF)
    await hass.async_block_till_done()
    assert _main(hass).state == "off", "HA must show what the unit is really doing"


async def test_queued_command_is_sent_if_the_first_is_never_confirmed(hass, aws, loaded):
    await _set(hass, "cool")
    await _set(hass, "off")
    await _wait(hass)
    assert aws.commands == [COOL, OFF]
    await _wait(hass, 2)
    assert aws.commands == [COOL, OFF, OFF], "it gets its own retry"
    await _wait(hass, 4)
    assert len(aws.commands) == 3


async def test_outside_change_replaces_ours(hass, aws, loaded):
    await _set(hass, "cool")
    await _set(hass, "heat")
    await _request(hass, aws, {"user": OFF["user"]})
    assert _main(hass).state == "off"
    await _update(hass, aws, {"user": OFF["user"]})
    await _wait(hass, 3)
    assert aws.commands == [COOL], "the remote was used last, so HA must not override it"


async def test_other_settings_do_not_wait(hass, aws, loaded):
    await _set(hass, "cool")
    await _call(hass, "set_temperature", _main(hass), temperature=22)
    await _call(hass, "turn_off", _zone(hass))
    assert len(aws.commands) == 3


async def test_quick_temperature_changes(hass, aws, loaded):
    await _set(hass, "cool")
    await _update(hass, aws, COOL)
    for temperature in (22, 23, 24.5):
        await _call(hass, "set_temperature", _main(hass), temperature=temperature)
    await _update(hass, aws, {"user": {"userSetCoolSetPoint_dC": 220, "vane": "x"}})
    assert _main(hass).attributes["temperature"] == 24.5
    assert loaded.user_data["vane"] == "x", "unrelated fields must still apply"
    assert aws.commands[1:] == [
        {"user": {"userSetCoolSetPoint_dC": 220}},
        {"user": {"userSetCoolSetPoint_dC": 245}},
    ]


async def test_dropped_connection_forgets_commands(hass, aws, loaded):
    await _set(hass, "cool")
    await _set(hass, "off")
    aws.connections[0].drop()
    await hass.async_block_till_done()
    await _wait(hass, 2)
    assert aws.commands == [COOL]


async def test_failed_send_is_reported(hass, aws, loaded):
    def fail(desired):
        raise OSError("publish failed")

    loaded._publish_desired_sync = fail
    with pytest.raises(OSError):
        await _set(hass, "cool")
    assert not loaded._unconfirmed and not loaded._queued
