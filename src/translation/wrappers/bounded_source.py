"""Adapter wrapping Beam BoundedSource for Twister2 TSet execution.

In the Java implementation, ``Twister2BoundedSource`` extends
``BaseSourceFunc<WindowedValue<T>>`` and adapts a Beam ``BoundedSource``
into a Twister2 source function that can be used in a TSet source.

The wrapper handles:
- Source splitting into parallel shards based on desired bundle size.
- Reader creation and element reading.
- Wrapping each element in a ``WindowedValue`` with the global window.

Reference:
    runners/twister2/src/main/java/org/apache/beam/runners/twister2/
        translation/wrappers/Twister2BoundedSource.java
"""

from __future__ import annotations

import logging
from typing import Any, Iterator

from src.translation.functions.dofn_function import WindowedValue

logger = logging.getLogger(__name__)


class Twister2BoundedSource:
    """Adapt a Beam BoundedSource for use in a Twister2 source TSet.

    This mirrors the Java ``Twister2BoundedSource`` class which:
    1. Receives a ``BoundedSource`` and pipeline options.
    2. Splits the source into sub-sources for parallel reading.
    3. Creates a reader and wraps each element in ``WindowedValue``.

    In the Twister2 TSet model, this acts as a ``SourceFunc`` that
    produces ``WindowedValue`` elements for downstream compute TSets.

    Args:
        source_class: Name of the source class (for logging/identification).
        split_bundle_size: Target size in bytes for each split shard.
        data: Optional iterable of data elements (for demonstration).
    """

    def __init__(
        self,
        source_class: str = "BoundedSource",
        split_bundle_size: int = 64 * 1024 * 1024,
        data: list[Any] | None = None,
    ) -> None:
        self.source_class = source_class
        self.split_bundle_size = split_bundle_size
        self.data = data or []
        self._splits: list[list[Any]] = []

    def split(self, desired_bundle_size: int, num_splits: int = 1) -> list[list[Any]]:
        """Split the source into sub-sources for parallel reading.

        In the Java implementation, this delegates to
        ``BoundedSource.split(desiredBundleSize, options)`` to produce
        a list of sub-sources.

        Args:
            desired_bundle_size: Target size per split in bytes.
            num_splits: Number of desired splits.

        Returns:
            List of data shards for parallel processing.
        """
        if not self.data:
            self._splits = [[]]
            return self._splits

        # Simple round-robin splitting
        self._splits = [[] for _ in range(max(1, num_splits))]
        for i, element in enumerate(self.data):
            self._splits[i % len(self._splits)].append(element)

        logger.info(
            "Split %s into %d shards (%d total elements).",
            self.source_class,
            len(self._splits),
            len(self.data),
        )
        return self._splits

    def read(self, split_index: int = 0) -> Iterator[WindowedValue]:
        """Read elements from a split and wrap them in WindowedValue.

        In the Java implementation, this creates a ``BoundedReader`` and
        iterates via ``start()`` / ``advance()`` / ``getCurrent()``,
        wrapping each element in ``WindowedValue.timestampedValueInGlobalWindow()``.

        Args:
            split_index: Which split to read from.

        Yields:
            ``WindowedValue`` wrapping each source element.
        """
        if not self._splits:
            self.split(self.split_bundle_size)

        shard = self._splits[min(split_index, len(self._splits) - 1)]
        logger.debug(
            "Reading %d elements from split %d of %s.",
            len(shard),
            split_index,
            self.source_class,
        )

        for element in shard:
            yield WindowedValue(
                value=element,
                timestamp=0.0,
                windows=["GlobalWindow"],
            )

    def __repr__(self) -> str:
        return (
            f"Twister2BoundedSource(source_class={self.source_class!r}, "
            f"elements={len(self.data)}, splits={len(self._splits)})"
        )
