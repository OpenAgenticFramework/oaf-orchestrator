# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A run's release generation (contract M09 *Amendments (2026-12-09, OpenAgenticFramework#33)*,
*(2026-12-09, OpenAgenticFramework#34)* and *(2026-12-10, OpenAgenticFramework#35)*) against a
real database.

* ``start_run`` records the frozen version's generation, else the current one, with
  ``run.run.generation_assigned``;
* the claim starts the image the run's generation names, not the descriptor file's, and
  ``get_run_pins`` names that image;
* a replayed start returns the run on its original generation;
* with no generation recorded anywhere (an api from before #33) nothing changes;
* ``generations_in_use`` names a live run's generation and not an ended one's.
"""

from tests.db.support import AGENT_ID, start_request, wiring
from tests.db.test_reaper import event_types
from tests.dbfixtures import Rows
from tests.fakes import IMAGE_DIGEST, OLD_GENERATION_IMAGE, frozen_agent

OLD = "sha256:" + "a" * 64
NEW = "sha256:" + "b" * 64


async def test_a_run_of_a_published_version_records_the_versions_generation_not_the_current_one(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.generations.record(OLD, OLD_GENERATION_IMAGE, current=False)
    kit.generations.record(NEW, IMAGE_DIGEST)
    kit.agents.publish(AGENT_ID, 1, frozen_agent().model_copy(update={"release_generation": OLD}))

    run = await kit.service.start_run(caller.context(), start_request())
    pins = await kit.service.get_run_pins(caller.context(), run.id)
    active = await kit.worker.claim_and_start()

    assert pins.release_generation == OLD
    assert pins.image_versions == {"minimal@1": OLD_GENERATION_IMAGE}
    assert active is not None
    assert kit.runner.specs[-1].image == OLD_GENERATION_IMAGE
    assert kit.generations.current_asked == 0
    assert "run.run.generation_assigned" in event_types(su, run.id)


async def test_a_run_with_no_frozen_generation_records_the_current_one_and_starts_its_image(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.generations.record(OLD, OLD_GENERATION_IMAGE)

    run = await kit.service.start_run(caller.context(), start_request())
    kit.generations.record(NEW, IMAGE_DIGEST)  # an upgrade between the start and the claim
    active = await kit.worker.claim_and_start()

    pins = await kit.service.get_run_pins(caller.context(), run.id)
    assert pins.release_generation == OLD
    assert active is not None and kit.runner.specs[-1].image == OLD_GENERATION_IMAGE


async def test_a_replayed_start_after_an_upgrade_returns_the_run_on_its_original_generation(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.generations.record(OLD, OLD_GENERATION_IMAGE)
    first = await kit.service.start_run(caller.context(), start_request(key="idem-gen-1"))
    kit.generations.record(NEW, IMAGE_DIGEST)

    again = await kit.service.start_run(caller.context(), start_request(key="idem-gen-1"))

    assert again.id == first.id
    assert (await kit.service.get_run_pins(caller.context(), first.id)).release_generation == OLD
    assert event_types(su, first.id).count("run.run.generation_assigned") == 1


async def test_with_no_generation_recorded_a_run_resolves_from_the_file_as_before(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)

    run = await kit.service.start_run(caller.context(), start_request())
    pins = await kit.service.get_run_pins(caller.context(), run.id)
    active = await kit.worker.claim_and_start()

    assert pins.release_generation is None and pins.image_versions == {}
    assert active is not None and kit.runner.specs[-1].image == IMAGE_DIGEST
    assert "run.run.generation_assigned" not in event_types(su, run.id)


async def test_generations_in_use_names_a_waiting_runs_generation_and_not_a_finished_runs(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.generations.record(OLD, OLD_GENERATION_IMAGE)
    ended = await kit.service.start_run(caller.context(), start_request(key="idem-gen-ended"))
    await kit.service.cancel_run(caller.context(), ended.id, "user_cancelled")
    kit.generations.record(NEW, IMAGE_DIGEST)
    await kit.service.start_run(caller.context(), start_request(key="idem-gen-waiting"))

    assert await kit.service.generations_in_use() == [NEW]
