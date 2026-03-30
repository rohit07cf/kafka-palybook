"""DLQ inspector that reads dead-letter messages and prints full context.

For each DLQ entry, displays:
- Original payload (the raw content that caused the failure)
- Error reason (why it was classified as poison)
- Source partition and offset (where it came from)

Useful for operational debugging and diagnosing upstream producer issues.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info, log_error

# ---------------------------------------------------------------------------
# Topic and group definitions
# ---------------------------------------------------------------------------
DLQ_TOPIC = "incoming-events.dlq"
GROUP_ID = "dlq-inspector"

# ---------------------------------------------------------------------------
# Header helpers
# ---------------------------------------------------------------------------


def extract_headers(headers: list[tuple[str, bytes]] | None) -> dict[str, str]:
    """Convert Kafka headers list to a plain dict."""
    if not headers:
        return {}
    result: dict[str, str] = {}
    for key, value in headers:
        try:
            result[key] = value.decode("utf-8") if value else ""
        except (UnicodeDecodeError, AttributeError):
            result[key] = repr(value)
    return result


# ---------------------------------------------------------------------------
# Display
# ---------------------------------------------------------------------------

_dlq_count = 0


def inspect_dead_letter(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Display a single DLQ message with full context."""
    global _dlq_count
    _dlq_count += 1

    header_dict = extract_headers(headers)

    print()
    print("=" * 72)
    print(f"  DEAD LETTER #{_dlq_count}")
    print("=" * 72)

    # --- Source information from headers -----------------------------------
    print(f"  DLQ Partition : {partition}")
    print(f"  DLQ Offset    : {offset}")
    print(f"  Message Key   : {key or '(none)'}")
    print()

    # --- Error context from headers ----------------------------------------
    print("  --- Error Context (from headers) ---")
    print(f"  Error Reason    : {header_dict.get('error_reason', '(not set)')}")
    print(f"  Source Topic    : {header_dict.get('source_topic', '(not set)')}")
    print(f"  Source Partition : {header_dict.get('source_partition', '(not set)')}")
    print(f"  Source Offset   : {header_dict.get('source_offset', '(not set)')}")
    print()

    # --- DLQ envelope (parsed value) ---------------------------------------
    if isinstance(value, dict):
        print("  --- DLQ Envelope ---")
        print(f"  Error Reason      : {value.get('error_reason', '(not set)')}")
        print(f"  Source Topic      : {value.get('source_topic', '(not set)')}")
        print(f"  Source Partition   : {value.get('source_partition', '(not set)')}")
        print(f"  Source Offset     : {value.get('source_offset', '(not set)')}")
        print(f"  Source Key        : {value.get('source_key', '(not set)')}")
        print()
        print("  --- Original Payload ---")
        original = value.get("original_payload_b64", "(not available)")
        # Try to pretty-print if the original payload is valid JSON.
        try:
            parsed = json.loads(original)
            print(f"  {json.dumps(parsed, indent=4, ensure_ascii=False)}")
        except (json.JSONDecodeError, TypeError):
            print(f"  {original}")
    else:
        print("  --- Raw Value ---")
        if isinstance(value, (bytes, bytearray)):
            print(f"  {value.decode('utf-8', errors='replace')}")
        else:
            print(f"  {value}")

    print("=" * 72)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== DLQ Inspector ===")
    log_info(f"Reading from: {DLQ_TOPIC}")
    log_info("Displaying full context for each dead letter...")
    print()

    consumer = BaseConsumer(
        group_id=GROUP_ID,
        config_overrides={"auto.offset.reset": "earliest"},
    )
    consumer.consume_loop(
        topics=[DLQ_TOPIC],
        handler_fn=inspect_dead_letter,
        max_messages=20,
    )

    print()
    log_info(f"Inspected {_dlq_count} dead letter(s) total.")


if __name__ == "__main__":
    main()
