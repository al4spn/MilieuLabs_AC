"""Random quick presses against a simulated unit with the real one's flaw."""
import random

import pytest

from .test_climate import _call, _main
from .test_commands import _wait

MODES = {"cool": "USER_COOLING", "heat": "USER_HEATING", "off": "USER_OFF"}


class Unit:
    """Confirms one change at a time, wiping any newer one as it does."""

    def __init__(self, aws) -> None:
        self.aws = aws
        self.seen = 0
        self.running = None
        self.working_on = None

    def collect(self) -> None:
        for command in self.aws.commands[self.seen:]:
            self.aws.request(command)
            if self.working_on is None:
                self.working_on = command
        self.seen = len(self.aws.commands)

    def confirm(self) -> None:
        if self.working_on is not None:
            command, self.working_on = self.working_on, None
            self.running = command.get("user", {}).get("userMode", self.running)
            self.aws.update(command)


@pytest.mark.parametrize("seed", range(20))
async def test_unit_ends_up_in_the_last_mode_chosen(hass, aws, loaded, seed):
    rng = random.Random(seed)
    unit = Unit(aws)
    mode = None
    for _ in range(12):
        mode = rng.choice([m for m in MODES if m != mode])
        await _call(hass, "set_hvac_mode", _main(hass), hvac_mode=mode)
        assert _main(hass).state == mode
        unit.collect()
        await hass.async_block_till_done()
        assert _main(hass).state == mode
        if rng.random() < 0.4:
            unit.confirm()
            await hass.async_block_till_done()
            assert _main(hass).state == mode, "screen flipped back"
            unit.collect()
    for _ in range(4):
        unit.confirm()
        await hass.async_block_till_done()
        unit.collect()
    await _wait(hass, 2)
    assert unit.running == MODES[mode]
    assert _main(hass).state == mode
