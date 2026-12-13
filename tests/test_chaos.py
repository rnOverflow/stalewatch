import asyncio

from app.chaos import Chaos


def recorder():
    sent = []

    def send(name):
        async def run():
            sent.append(name)

        return run

    return sent, send


async def test_no_faults_sends_immediately():
    sent, send = recorder()
    assert await Chaos().deliver(send("a")) is True
    assert sent == ["a"]


async def test_drop_never_sends():
    sent, send = recorder()
    chaos = Chaos(drop_p=1)
    chaos.faults = {"drop"}
    assert await chaos.deliver(send("a")) is False
    assert sent == []


async def test_reorder_swaps_two_messages():
    sent, send = recorder()
    chaos = Chaos()
    chaos.faults = {"reorder"}
    chaos.spawn(chaos.deliver(send("a")))
    chaos.spawn(chaos.deliver(send("b")))
    await chaos.drain()
    assert sent == ["b", "a"]


async def test_lone_message_is_released():
    sent, send = recorder()
    chaos = Chaos(max_delay=0.05)
    chaos.faults = {"reorder"}
    assert await asyncio.wait_for(chaos.deliver(send("a")), 0.5) is True
    assert sent == ["a"]


async def test_cancel_stops_pending_work():
    sent, send = recorder()
    chaos = Chaos(max_delay=0.05)
    chaos.faults = {"delay"}
    task = chaos.spawn(chaos.deliver(send("a")))
    await asyncio.sleep(0)  # let it reach the delay
    await chaos.cancel()
    assert task.cancelled()
    await asyncio.sleep(0.1)
    assert sent == []
