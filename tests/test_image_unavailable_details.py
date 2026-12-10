# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A run whose box the host could not fetch names the image (oaf-runner: an admitted image the
host does not hold is pulled by its digest, and refused ``box.start_failed`` with
``reason: image_unavailable`` and the image when it cannot be)."""

from types import SimpleNamespace

from oaf_kernel.errors import ApiError

from oaf_orchestrator.engine.worker import _refusal_details, _terminal_payload

IMAGE = "ghcr.io/openagenticframework/oaf-engines-minimal@sha256:" + "71" * 32


def _start_failed(**details: object) -> ApiError:
    return ApiError("box.start_failed", status=503, details=details)


def _ended(refusal_details: dict[str, str] | None) -> SimpleNamespace:
    return SimpleNamespace(cancel=None, failed_step=None, refusal_details=refusal_details)


def test_an_image_the_host_could_not_fetch_is_recorded_with_the_image() -> None:
    refused = _start_failed(reason="image_unavailable", image=IMAGE, extra="not copied")

    shown = _refusal_details(refused)

    assert shown == {"reason": "image_unavailable", "image": IMAGE}
    assert _terminal_payload(_ended(shown), "failed", "box.start_failed") == {
        "reason": "box.start_failed",
        "details": {"reason": "image_unavailable", "image": IMAGE},
    }


def test_any_other_start_failure_stays_its_code_alone() -> None:
    assert _refusal_details(_start_failed()) is None
    assert _refusal_details(_start_failed(reason="something_else", image=IMAGE)) is None
    assert _terminal_payload(_ended(None), "failed", "box.start_failed") == {
        "reason": "box.start_failed"
    }


def test_another_refusal_records_no_details() -> None:
    refused = ApiError(
        "box.image_not_allowed", status=400, details={"reason": "image_unavailable", "image": IMAGE}
    )
    assert _refusal_details(refused) is None
