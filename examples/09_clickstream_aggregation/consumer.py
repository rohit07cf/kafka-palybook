"""
Example 09 -- Clickstream Aggregation Consumer
================================================
Subscribes to the ``page-views`` topic and maintains in-memory page view
counts per page URL per 10-second tumbling window.

Each event's timestamp is floored to the nearest 10-second boundary to
determine its window.  Every 10 seconds (checked on each poll cycle) the
consumer prints a summary table of completed windows and evicts them.

Run:
    python consumer.py
"""

import json
import os
import sys
import time
from collections import defaultdict
from typing import Any

# ---------------------------------------------------------------------------
# Allow imports from the repo root so we can reach the `common` package.
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOPIC = "page-views"
GROUP_ID = "clickstream-aggregator"
WINDOW_SIZE_SECONDS = 10

# ---------------------------------------------------------------------------
# In-memory aggregation state
# ---------------------------------------------------------------------------
# Dict keyed by (page_url, window_start_epoch) -> count
window_counts: dict[tuple[str, float], int] = defaultdict(int)

# Track the last time we printed a summary so we can do it periodically.
last_summary_time: float = time.time()


def floor_to_window(epoch: float) -> float:
    """Floor an epoch timestamp to the start of its tumbling window."""
    return (epoch // WINDOW_SIZE_SECONDS) * WINDOW_SIZE_SECONDS


def print_window_summary() -> None:
    """Print and evict completed windows.

    A window is considered complete when the current wall-clock time has
    moved past its end boundary.
    """
    now = time.time()
    current_window_start = floor_to_window(now)

    # Collect completed windows (window_start < current_window_start).
    completed: dict[tuple[str, float], int] = {}
    for (page_url, win_start), count in list(window_counts.items()):
        if win_start < current_window_start:
            completed[(page_url, win_start)] = count

    if not completed:
        return

    # Group by window for a nice table.
    windows: dict[float, dict[str, int]] = defaultdict(dict)
    for (page_url, win_start), count in completed.items():
        windows[win_start][page_url] = count

    for win_start in sorted(windows.keys()):
        win_end = win_start + WINDOW_SIZE_SECONDS
        start_str = time.strftime("%H:%M:%S", time.localtime(win_start))
        end_str = time.strftime("%H:%M:%S", time.localtime(win_end))

        log_info(f"--- Window [{start_str} - {end_str}) ---")

        pages = windows[win_start]
        for page_url in sorted(pages, key=pages.get, reverse=True):
            log_info(f"  {page_url:<30s}  {pages[page_url]:>5d} views")

        total = sum(pages.values())
        log_info(f"  {'TOTAL':<30s}  {total:>5d} views")
        log_info("")

    # Evict completed windows from state.
    for key in completed:
        del window_counts[key]


def handle_message(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Process a single page_viewed event.

    Extracts the page_url and timestamp from the payload, floors the
    timestamp to its tumbling window, and increments the in-memory counter.
    """
    global last_summary_time

    if isinstance(value, dict):
        payload = value.get("payload", {})
        page_url = payload.get("page_url", key or "unknown")
        event_ts = payload.get("timestamp", time.time())

        # Determine which window this event belongs to.
        win_start = floor_to_window(event_ts)
        window_counts[(page_url, win_start)] += 1

        log_info(
            f"  +1 view: page={page_url} | "
            f"window={time.strftime('%H:%M:%S', time.localtime(win_start))} | "
            f"running_count={window_counts[(page_url, win_start)]}"
        )
    else:
        log_info(f"  -> non-JSON message: {value}")

    # Periodically print a summary of completed windows.
    now = time.time()
    if now - last_summary_time >= WINDOW_SIZE_SECONDS:
        print_window_summary()
        last_summary_time = now


def main() -> None:
    log_info(f"Starting clickstream aggregator | group_id={GROUP_ID} | topic={TOPIC}")
    log_info(f"Window size: {WINDOW_SIZE_SECONDS}s (tumbling)")
    log_info("Press Ctrl-C to stop.\n")

    consumer = BaseConsumer(group_id=GROUP_ID)

    try:
        consumer.consume_loop(
            topics=[TOPIC],
            handler_fn=handle_message,
        )
    finally:
        # Print any remaining window data on shutdown.
        log_info("\n--- Final summary (includes incomplete current window) ---")
        # Mark all windows as printable by treating them as completed.
        if window_counts:
            windows: dict[float, dict[str, int]] = defaultdict(dict)
            for (page_url, win_start), count in window_counts.items():
                windows[win_start][page_url] = count

            for win_start in sorted(windows.keys()):
                win_end = win_start + WINDOW_SIZE_SECONDS
                start_str = time.strftime("%H:%M:%S", time.localtime(win_start))
                end_str = time.strftime("%H:%M:%S", time.localtime(win_end))

                log_info(f"--- Window [{start_str} - {end_str}) ---")

                pages = windows[win_start]
                for page_url in sorted(pages, key=pages.get, reverse=True):
                    log_info(f"  {page_url:<30s}  {pages[page_url]:>5d} views")

                total = sum(pages.values())
                log_info(f"  {'TOTAL':<30s}  {total:>5d} views")
                log_info("")


if __name__ == "__main__":
    main()
