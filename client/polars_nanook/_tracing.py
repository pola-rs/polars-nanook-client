from __future__ import annotations

import functools
from typing import TYPE_CHECKING, Any, TypeVar, cast

from polars_nanook.polars_nanook import TraceSpan

if TYPE_CHECKING:
    from collections.abc import Callable

F = TypeVar("F", bound="Callable[..., Any]")


def traced(fn: F) -> F:
    name = getattr(fn, "__qualname__", "") or getattr(fn, "__name__", repr(fn))

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        with TraceSpan(name):
            return fn(*args, **kwargs)

    return cast("F", wrapper)
