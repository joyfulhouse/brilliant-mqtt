"""Limits for panel-library calls, and the bus-start fence for those that overrun.

Separate from ``bus`` so that ``virtual_sliders`` can use it without loading the
panel bus adapter.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

# Process-wide because the supervisor constructs a fresh adapter per retry.
# Holds unfinished resource closes and one guard per stuck panel-library call.
RESOURCE_CLOSE_TASKS: set[asyncio.Task[None]] = set()


def fence_bus_start(
    task: asyncio.Future[Any], late_close: Callable[[], Awaitable[None]] | None = None
) -> None:
    """Block the next bus start until a stuck *task* has settled.

    A call that finishes after its session was closed may have reopened its
    resource, so *late_close* runs before the block is lifted.
    """

    async def settle() -> None:
        await asyncio.wait({task})
        if task.cancelled():
            return
        task.exception()
        if late_close is not None:
            await late_close()

    guard = asyncio.create_task(settle(), name="bus-start-fence")
    RESOURCE_CLOSE_TASKS.add(guard)
    guard.add_done_callback(RESOURCE_CLOSE_TASKS.discard)


async def run_bounded(
    call: Awaitable[Any],
    timeout_s: float,
    label: str,
    late_close: Callable[[], Awaitable[None]] | None = None,
) -> Any:
    """Await one panel-library call for at most *timeout_s* seconds.

    ``asyncio.wait_for`` would still wait for a call that ignores cancellation.
    Such a call is fenced instead, like an unfinished resource close.
    """
    task = asyncio.ensure_future(call)
    try:
        await asyncio.wait({task}, timeout=timeout_s)
        if not task.done():
            raise TimeoutError(f"{label} did not finish in time")
        return task.result()
    finally:
        if not task.done():
            task.cancel()
            fence_bus_start(task, late_close)
        elif not task.cancelled():
            task.exception()
