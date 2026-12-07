# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Long-lived runs (P3-5c, design 6.6): the ordered input queue, pause to a snapshot, resume.

* ``resume`` -- what an input does: queued in ``seq`` order under the run's row lock, and a paused
  run put back in the queue for a fresh claim; and the in-place resume of a wait that kept its box.
* ``pause`` -- when an idle run is paused, and the write that pauses it.

The worker (``engine/worker.py``) calls both; the listener calls ``resume.queue_input``.
"""
