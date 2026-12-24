"""Tasks that must finish before the agent may open a new bus connection.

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
