import asyncio
import shutil
import subprocess
import time

import pytest

from remediator.bus import InMemoryBus, RedisStreamsBus
from remediator.events import Event, Topics


async def _roundtrip(bus):
    got_a, got_b = [], []

    async def a(ev):
        got_a.append(ev.payload["n"])

    async def b(ev):
        got_b.append(ev.payload["n"])
        if ev.payload["n"] == 2:
            raise RuntimeError("boom")

    dead = []

    async def dl(ev):
        dead.append(ev)

    bus.subscribe("t", "ga", a)
    bus.subscribe("t", "gb", b)
    bus.subscribe(Topics.DEAD_LETTER, "dlq", dl)
    await bus.start()
    for n in range(3):
        await bus.publish(Event(topic="t", source="test", payload={"n": n}))
    return got_a, got_b, dead


def test_in_memory_fanout_and_dead_letter():
    async def run():
        bus = InMemoryBus()
        got_a, got_b, dead = await _roundtrip(bus)
        await bus.drain()
        await bus.stop()
        return got_a, got_b, dead, bus

    got_a, got_b, dead, bus = asyncio.run(run())
    assert got_a == got_b == [0, 1, 2]
    assert len(dead) == 1 and dead[0].payload["event"]["payload"]["n"] == 2
    assert sum(1 for e in bus.audit.entries if e["kind"] == "event") == 4


@pytest.mark.skipif(not shutil.which("redis-server"), reason="redis-server not installed")
def test_redis_streams_bus(tmp_path):
    proc = subprocess.Popen(["redis-server", "--port", "6391", "--save", "", "--appendonly", "no",
                             "--dir", str(tmp_path)], stdout=subprocess.DEVNULL)
    try:
        time.sleep(0.5)

        async def run():
            bus = RedisStreamsBus("redis://127.0.0.1:6391/0", prefix=f"t{time.time_ns()}")
            got_a, got_b, dead = await _roundtrip(bus)
            for _ in range(50):
                if len(got_a) == 3 and len(got_b) == 3 and dead:
                    break
                await asyncio.sleep(0.1)
            await bus.stop()
            return got_a, got_b, dead

        got_a, got_b, dead = asyncio.run(run())
        assert got_a == got_b == [0, 1, 2]
        assert len(dead) == 1
    finally:
        proc.terminate()
        proc.wait()
