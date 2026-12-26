"""A Home Assistant instance talking to a fake AWS IoT."""
import asyncio
import copy
import threading
from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from homeassistant.components.climate import ClimateEntity
from homeassistant.config_entries import ConfigEntryState
from homeassistant.helpers import device_registry as dr
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.milieulabs_ac import climate, coordinator
from custom_components.milieulabs_ac.const import DOMAIN

LVR = "lvr-shadow"
HUB = "hub-shadow"

# Older cores available to the test harness use the un-prefixed climate names.
if not hasattr(ClimateEntity, "native_current_temperature"):
    for _cls in (climate.MilieuACMainClimate, climate.MilieuACZoneClimate):
        _cls.temperature_unit = "°C"
        for _name in (
            "current_temperature",
            "target_temperature",
            "target_temperature_low",
            "target_temperature_high",
        ):
            setattr(_cls, _name, property(lambda self, n=_name: getattr(self, f"native_{n}")))

INITIAL_STATE = {
    "online": True,
    "live": {"on": False, "mode": 1},
    "temperatureControlStatus": "IDLE",
    "user": {
        "userMode": "USER_OFF",
        "userSetCoolSetPoint_dC": 240,
        "userSetHeatSetPoint_dC": 200,
        "autoRangeStartSetPoint_dC": 230,
        "autoRangeEndSetPoint_dC": 250,
    },
    "Zone": {
        "zones": {"ZONE_1": {"name": "Office", "sensor": "S1", "state": "ON"}},
        "heads": {"HEAD_1": {"userMode": "USER_OFF"}},
    },
    "ZoneStatus": {"sensors": {"S1": {"roomTemp": 221}}},
}


def _future(error=None) -> Future:
    future = Future()
    if error:
        future.set_exception(error)
    else:
        future.set_result(None)
    return future


class FakeConnection:
    def __init__(self, aws, kwargs) -> None:
        self.aws = aws
        self.kwargs = kwargs
        self.disconnects = 0
        self.error = aws.connect_errors.pop(0) if aws.connect_errors else None

    def connect(self):
        return _future(self.error)

    def disconnect(self):
        self.disconnects += 1
        return _future()

    def drop(self) -> None:
        """Simulate AWS closing the connection, from the SDK's own thread."""
        _run_in_thread(
            lambda: self.kwargs["on_connection_interrupted"](connection=self, error="dropped")
        )


class FakeShadowClient:
    def __init__(self, connection) -> None:
        self._aws = connection.aws

    def __getattr__(self, name):
        def subscribe(request, qos, callback):
            self._aws.callbacks[(name, request.thing_name)] = callback
            return _future(), "topic"

        def publish(request, qos):
            self._aws.published.append((name, request))
            return _future()

        return subscribe if name.startswith("subscribe") else publish


class FakeAws:
    def __init__(self) -> None:
        self.connect_errors: list = []
        self.connections: list[FakeConnection] = []
        self.callbacks: dict = {}
        self.published: list = []

    def build_connection(self, **kwargs):
        self.connections.append(FakeConnection(self, kwargs))
        return self.connections[-1]

    @property
    def commands(self) -> list[dict]:
        return [r.state.desired for name, r in self.published if name == "publish_update_shadow"]

    def _deliver(self, topic, reported, desired) -> None:
        response = SimpleNamespace(
            state=SimpleNamespace(reported=reported, desired=desired), metadata=None
        )
        _run_in_thread(lambda: self.callbacks[(topic, LVR)](response))

    def update(self, reported) -> None:
        """The unit reports its state."""
        self._deliver("subscribe_to_update_shadow_accepted", reported, None)

    def request(self, desired) -> None:
        """Something asks for a change: the remote, the app, or our own echo."""
        self._deliver("subscribe_to_update_shadow_accepted", None, desired)

    def full_state(self, reported, desired=None) -> None:
        self._deliver("subscribe_to_get_shadow_accepted", reported, desired)


def _run_in_thread(func) -> None:
    thread = threading.Thread(target=func)
    thread.start()
    thread.join()


@pytest.fixture(autouse=True)
def _custom_integrations(enable_custom_integrations):
    yield


@pytest.fixture
def aws():
    fake = FakeAws()
    real_sleep = asyncio.sleep

    async def sleep(delay, *args):
        # Skip reconnect back-off; leave the 12 h refresh asleep.
        await real_sleep(delay if delay > 1000 else 0)

    credentials = {"AccessKeyId": "a", "SecretKey": "b", "SessionToken": "c"}
    with (
        patch(
            "awsiot.mqtt_connection_builder.websockets_with_default_aws_signing",
            fake.build_connection,
        ),
        patch("awsiot.iotshadow.IotShadowClient", FakeShadowClient),
        patch.object(
            coordinator.MilieulabsacCoordinator,
            "_get_iot_credentials_sync",
            lambda self: credentials,
        ),
        patch.object(
            dr.DeviceRegistry,
            "async_get_device_by_identifier",
            lambda self, identifier, entry_id: None,
            create=True,
        ),
        patch.object(coordinator.asyncio, "sleep", sleep),
    ):
        yield fake


@pytest.fixture
def entry(hass):
    config_entry = MockConfigEntry(
        domain=DOMAIN,
        data={
            "id_token": "id",
            "refresh_token": "refresh",
            "hub_shadow_name": HUB,
            "lvr_shadow_name": LVR,
        },
    )
    config_entry.add_to_hass(hass)
    return config_entry


@pytest.fixture
async def loaded(hass, aws, entry):
    """The integration, set up and holding INITIAL_STATE."""
    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    assert entry.state is ConfigEntryState.LOADED
    aws.full_state(copy.deepcopy(INITIAL_STATE))
    await hass.async_block_till_done()
    yield hass.data[DOMAIN][entry.entry_id]["coordinator"]
    if entry.state is ConfigEntryState.LOADED:
        assert await hass.config_entries.async_unload(entry.entry_id)
