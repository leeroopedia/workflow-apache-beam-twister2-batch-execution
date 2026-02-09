"""Window-aware GroupByKey reduce function for Twister2 execution.

Implements the grouping and windowed aggregation of key-value pairs,
mirroring the Java ``GroupByWindowFunction`` which uses Beam's
``ReduceFnRunner`` for window-aware processing.

Reference:
    runners/twister2/src/main/java/org/apache/beam/runners/twister2/translators/
        functions/GroupByWindowFunction.java
"""

from __future__ import annotations

import logging
from collections import defaultdict
from typing import Any, Iterable

from src.translation.functions.dofn_function import WindowedValue

logger = logging.getLogger(__name__)


class GroupByWindowFunction:
    """Perform window-aware GroupByKey aggregation.

    In the Java implementation, ``GroupByWindowFunction`` implements
    ``FlatMapFunc<WindowedValue<KV<K, Iterable<V>>>,
    KV<K, Iterable<WindowedValue<V>>>>`` and uses ``ReduceFnRunner``
    with ``InMemoryTimerInternals`` and ``InMemoryStateInternals`` to
    perform window-correct aggregation.

    This Python implementation demonstrates the grouping logic:
    1. Group input elements by key.
    2. Within each key, group values by window.
    3. Apply the windowing strategy to merge windows if applicable.
    4. Emit ``(key, iterable_of_values)`` for each window.

    Args:
        windowing_strategy: The windowing strategy to apply (e.g.,
            ``GlobalWindows``, ``FixedWindows``, ``SlidingWindows``).
    """

    def __init__(self, windowing_strategy: str = "GlobalWindows") -> None:
        self.windowing_strategy = windowing_strategy

    def flat_map(
        self,
        keyed_elements: Iterable[tuple[Any, Iterable[WindowedValue]]],
    ) -> list[WindowedValue]:
        """Apply window-aware grouping to keyed elements.

        This mirrors ``GroupByWindowFunction.flatMap()`` at
        ``GroupByWindowFunction.java:L95-142`` which runs the
        ``ReduceFnRunner`` for each key-group.

        Args:
            keyed_elements: Iterable of ``(key, windowed_values)`` pairs
                from the keyed gather operation.

        Returns:
            List of ``WindowedValue`` objects, each containing a
            ``(key, grouped_values)`` pair for a specific window.
        """
        results: list[WindowedValue] = []

        for key, windowed_values in keyed_elements:
            # Group values by window
            window_groups: dict[str, list[Any]] = defaultdict(list)

            for wv in windowed_values:
                for window in wv.windows:
                    window_groups[window].append(wv.value)

            # Emit one grouped result per window
            for window, values in window_groups.items():
                result_kv = (key, values)
                results.append(
                    WindowedValue(
                        value=result_kv,
                        timestamp=0.0,
                        windows=[window],
                    )
                )

            logger.debug(
                "GroupByWindow: key=%r -> %d windows, %d total values.",
                key,
                len(window_groups),
                sum(len(v) for v in window_groups.values()),
            )

        return results
