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


async def test_fills_do_not_change_which_messages_drop():
    _, send = recorder()

    async def outcomes(fills):
        chaos = Chaos(max_delay=0, drop_p=0.5)
        chaos.faults = {"fill", "drop"}
        results = []
        for _ in range(20):
            if fills:
                await chaos.before_fill(1)
            results.append(await chaos.deliver(send("a")))
        return results

    assert await outcomes(fills=False) == await outcomes(fills=True)


async def test_cancel_discards_spawned_held_message():
    sent, send = recorder()
    chaos = Chaos(max_delay=0.05)
    chaos.faults = {"reorder"}
    chaos.spawn(chaos.deliver(send("a")))
    await asyncio.sleep(0)  # let it be held
    await chaos.cancel()
    await asyncio.sleep(0.1)
    assert sent == []


async def test_cancel_discards_awaited_held_message():
    sent, send = recorder()
    chaos = Chaos(max_delay=0.05)
    chaos.faults = {"reorder"}
    held = asyncio.create_task(chaos.deliver(send("a")))
    await asyncio.sleep(0)
    await chaos.cancel()
    assert await held is False
    assert sent == []


async def test_cancel_discards_released_message_not_yet_sent():
    sent, send = recorder()
    chaos = Chaos()
    chaos.faults = {"reorder"}
    held = asyncio.create_task(chaos.deliver(send("a")))
    await asyncio.sleep(0)
    await chaos.deliver(send("b"))  # releases "a", which has not resumed yet
    await chaos.cancel()
    assert await held is False
    assert sent == ["b"]


async def test_cancel_waits_for_held_message_being_sent():
    sent = []

    async def slow():
        await asyncio.sleep(0.05)
        sent.append("a")

    chaos = Chaos(max_delay=0.01)
    chaos.faults = {"reorder"}
    held = asyncio.create_task(chaos.deliver(slow))
    await asyncio.sleep(0.03)  # past max_delay, so the send is under way
    await chaos.cancel()
    assert sent == ["a"]
    assert await held is True
