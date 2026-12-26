"""MQTT connection lifecycle."""
from unittest.mock import patch

from homeassistant.config_entries import ConfigEntryState

from custom_components.milieulabs_ac import coordinator
from .conftest import HUB, LVR


def _expired(self):
    raise coordinator._TokenExpiredError


async def _settle(hass) -> None:
    for _ in range(30):
        await hass.async_add_executor_job(lambda: None)
        await hass.async_block_till_done(wait_background_tasks=False)


def _flow_sources(hass) -> list[str]:
    return [f["context"]["source"] for f in hass.config_entries.flow.async_progress()]


async def test_unreachable_at_startup_is_retried(hass, aws, entry):
    aws.connect_errors = [OSError("no network")]
    await hass.config_entries.async_setup(entry.entry_id)
    assert entry.state is ConfigEntryState.SETUP_RETRY
    assert aws.connections[0].disconnects == 1

    await hass.config_entries.async_reload(entry.entry_id)
    assert entry.state is ConfigEntryState.LOADED
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_expired_login_at_startup_asks_for_login(hass, aws, entry):
    with patch.object(
        coordinator.MilieulabsacCoordinator, "_get_iot_credentials_sync", _expired
    ):
        await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
    assert entry.state is ConfigEntryState.SETUP_ERROR
    assert _flow_sources(hass) == ["reauth"]


async def test_reconnect_keeps_trying_after_failures(hass, aws, loaded):
    aws.connect_errors = [OSError("timeout"), OSError("refused")]
    first = aws.connections[0]
    first.drop()
    await _settle(hass)

    assert loaded._mqtt_connection is aws.connections[3]
    assert [c.disconnects for c in aws.connections] == [1, 1, 1, 0]
    assert not loaded._token_refresh_task.done()

    first.drop()
    await _settle(hass)
    assert loaded._mqtt_connection is aws.connections[3], "stale connection interfered"

    aws.connections[3].drop()
    await _settle(hass)
    assert loaded._mqtt_connection is aws.connections[4]


async def test_expired_login_during_reconnect_asks_for_login(hass, aws, loaded):
    with patch.object(
        coordinator.MilieulabsacCoordinator, "_get_iot_credentials_sync", _expired
    ):
        aws.connections[0].drop()
        await _settle(hass)
    assert _flow_sources(hass) == ["reauth"]


async def test_unload_disconnects(hass, aws, loaded, entry):
    assert await hass.config_entries.async_unload(entry.entry_id)
    assert aws.connections[0].disconnects == 1


async def test_periodic_refresh_requests_both_shadows(hass, aws, loaded):
    aws.published.clear()
    await loaded.async_refresh()
    assert [(n, r.thing_name) for n, r in aws.published] == [
        ("publish_get_shadow", LVR),
        ("publish_get_shadow", HUB),
    ]
