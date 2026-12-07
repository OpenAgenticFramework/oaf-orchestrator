# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The worker process applies deadlines on a task of its own (review round 1): a run the claim
loop is driving for a long time does not starve them. The lease reaper (A21) runs on a task of
its own too (oaf-orchestrator#54)."""

import asyncio

from oaf_orchestrator import worker_main
from oaf_orchestrator.settings import Settings


class _Busy:
    def __init__(self) -> None:
        self.sweeps = 0
        self.release = asyncio.Event()

    async def run_once(self) -> str | None:
        await self.release.wait()  # one very long run
        return None

    async def apply_deadlines(self) -> int:
        self.sweeps += 1
        return 0


async def test_deadlines_are_swept_while_a_run_is_being_driven() -> None:
    worker = _Busy()
    stopping = asyncio.Event()
    settings = Settings(idle_poll_s=0.01)
    claim = asyncio.create_task(worker_main._claim_loop(settings, worker, stopping))
    sweep = asyncio.create_task(worker_main._deadline_loop(settings, worker, stopping))
    for _ in range(40):  # bounded: two sweeps within ~2 s while run_once is held, or fail
        await asyncio.sleep(0.1)
        if worker.sweeps >= 2:
            break
    assert worker.sweeps >= 2
    assert not claim.done()
    stopping.set()
    worker.release.set()
    await asyncio.wait_for(asyncio.gather(claim, sweep), timeout=5)


class _BusyReaper(_Busy):
    def __init__(self) -> None:
        super().__init__()
        self.reaps = 0

    async def reap_expired(self) -> list[object]:
        self.reaps += 1
        return []


async def test_the_reaper_sweeps_while_a_run_is_being_driven() -> None:
    """``_loop`` starts the reap loop beside the claim loop: a worker driving one long run still
    sweeps lapsed leases, so another worker's dead run is not left ``running``."""
    worker = _BusyReaper()
    settings = Settings(idle_poll_s=0.01, reap_every_s=0.05)
    loop = asyncio.create_task(worker_main._loop(settings, worker))
    try:
        for _ in range(40):  # bounded: two sweeps within ~2 s while run_once is held, or fail
            await asyncio.sleep(0.05)
            if worker.reaps >= 2:
                break
        assert worker.reaps >= 2
        assert not loop.done()
    finally:
        loop.cancel()
        worker.release.set()
        try:
            await loop
        except asyncio.CancelledError:
            pass


def test_the_default_sweep_is_the_renewal_interval() -> None:
    """The bound worker_main documents: a dead run is reaped at most lease + one sweep interval
    after its last renewal, and the interval is the heartbeat's 10 seconds."""
    assert Settings().reap_every_s == 10.0


async def test_a_reap_loop_survives_a_failed_sweep() -> None:
    """A sweep that raises is logged and tried again on the next pass; the loop does not die."""

    class Flaky:
        def __init__(self) -> None:
            self.calls = 0

        async def reap_expired(self) -> list[object]:
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("the database is restarting")
            return []

    flaky = Flaky()
    stopping = asyncio.Event()
    reaping = asyncio.create_task(
        worker_main._reap_loop(Settings(reap_every_s=0.05), flaky, stopping)
    )
    for _ in range(100):  # bounded: a second sweep within ~5 s, or fail
        await asyncio.sleep(0.05)
        if flaky.calls >= 2:
            break
    stopping.set()
    await asyncio.wait_for(reaping, timeout=5)
    assert flaky.calls >= 2


async def test_the_claim_loop_claims_again_after_a_run_that_raised() -> None:
    """oaf-orchestrator#69: a run the worker gave up on -- its database connection failed for a
    whole lease -- raises out of ``run_once``. The loop logs it and claims again; it does not
    take the process down with it."""

    class GaveUp:
        def __init__(self) -> None:
            self.calls = 0

        async def run_once(self) -> str | None:
            self.calls += 1
            if self.calls == 1:
                raise OSError("the database peer went away")
            return None

    worker = GaveUp()
    stopping = asyncio.Event()
    claiming = asyncio.create_task(
        worker_main._claim_loop(Settings(idle_poll_s=0.01), worker, stopping)
    )
    for _ in range(100):  # bounded: a second claim within ~5 s, or fail
        await asyncio.sleep(0.05)
        if worker.calls >= 2 or claiming.done():
            break
    stopping.set()
    await asyncio.wait_for(claiming, timeout=5)
    assert worker.calls >= 2
