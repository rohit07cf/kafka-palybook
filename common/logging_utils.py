"""Structured logging helpers using rich console for colored output."""

from __future__ import annotations

import traceback
from datetime import datetime, timezone

from rich.console import Console

console = Console()


def _timestamp() -> str:
    """Return an ISO-8601 UTC timestamp."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def log_produced(
    topic: str,
    partition: int,
    offset: int,
    key: str | None,
    event_id: str | None = None,
) -> None:
    """Log a successfully produced message."""
    parts = [
        f"[bold green]PRODUCED[/bold green]",
        f"topic={topic}",
        f"partition={partition}",
        f"offset={offset}",
        f"key={key}",
    ]
    if event_id:
        parts.append(f"event_id={event_id}")
    console.print(f"[dim]{_timestamp()}[/dim] " + " | ".join(parts))


def log_consumed(
    topic: str,
    partition: int,
    offset: int,
    key: str | None,
    event_id: str | None = None,
) -> None:
    """Log a consumed message."""
    parts = [
        f"[bold cyan]CONSUMED[/bold cyan]",
        f"topic={topic}",
        f"partition={partition}",
        f"offset={offset}",
        f"key={key}",
    ]
    if event_id:
        parts.append(f"event_id={event_id}")
    console.print(f"[dim]{_timestamp()}[/dim] " + " | ".join(parts))


def log_error(msg: str, exc: BaseException | None = None) -> None:
    """Log an error, optionally including an exception traceback."""
    console.print(f"[dim]{_timestamp()}[/dim] [bold red]ERROR[/bold red] {msg}")
    if exc:
        console.print(f"  [red]{traceback.format_exception_only(type(exc), exc)[-1].strip()}[/red]")


def log_info(msg: str) -> None:
    """Log an informational message."""
    console.print(f"[dim]{_timestamp()}[/dim] [bold blue]INFO[/bold blue] {msg}")


def log_retry(topic: str, attempt: int, event_id: str) -> None:
    """Log a retry attempt for a message."""
    console.print(
        f"[dim]{_timestamp()}[/dim] [bold yellow]RETRY[/bold yellow] "
        f"topic={topic} | attempt={attempt} | event_id={event_id}"
    )


def log_dlq(topic: str, event_id: str, reason: str) -> None:
    """Log a message being sent to the dead-letter queue."""
    console.print(
        f"[dim]{_timestamp()}[/dim] [bold magenta]DLQ[/bold magenta] "
        f"topic={topic} | event_id={event_id} | reason={reason}"
    )
