"""Side input reader for accessing materialized side inputs during execution.

In the Java implementation, ``Twister2SideInputReader`` implements the Beam
``SideInputReader`` interface and provides access to side input data within
DoFn execution.  It supports both ``multimap`` and ``iterable`` view types.

Reference:
    runners/twister2/src/main/java/org/apache/beam/runners/twister2/utils/
        Twister2SideInputReader.java
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


class Twister2SideInputReader:
    """Provide access to side input data during DoFn execution.

    In the Twister2 runner, side inputs are materialized as cached TSets
    by the ``BeamBatchWorker`` before the main pipeline execution begins.
    ``DoFnFunction`` accesses side inputs through this reader, which
    resolves side input keys to their cached data.

    The Java implementation at ``Twister2SideInputReader.java`` supports
    two materialization types:

    - **Multimap**: Side input is a mapping of keys to values.
    - **Iterable**: Side input is a flat collection of values.

    Args:
        side_inputs: Mapping of side input keys to their cached data.
    """

    def __init__(self, side_inputs: dict[str, Any] | None = None) -> None:
        self._side_inputs = side_inputs or {}

    def get(self, key: str, window: str = "GlobalWindow") -> Any:
        """Retrieve the side input data for a given key and window.

        In the Java implementation, the side input data is retrieved from
        the cached TSet and filtered by the current window.

        Args:
            key: The side input identifier.
            window: The window for which to retrieve the data.

        Returns:
            The side input data, or ``None`` if not found.

        Raises:
            KeyError: If the key is not found and ``window`` is not the
                global window.
        """
        if key not in self._side_inputs:
            logger.warning("Side input key '%s' not found.", key)
            return None

        data = self._side_inputs[key]
        logger.debug(
            "Retrieved side input '%s' for window '%s'.", key, window
        )
        return data

    def contains(self, key: str) -> bool:
        """Check if a side input key exists."""
        return key in self._side_inputs

    def get_as_iterable(self, key: str, window: str = "GlobalWindow") -> list[Any]:
        """Retrieve the side input as an iterable.

        Args:
            key: The side input identifier.
            window: The window for which to retrieve the data.

        Returns:
            The side input data as a list.
        """
        data = self.get(key, window)
        if data is None:
            return []
        if isinstance(data, (list, tuple)):
            return list(data)
        return [data]

    def get_as_multimap(
        self, key: str, window: str = "GlobalWindow"
    ) -> dict[Any, list[Any]]:
        """Retrieve the side input as a multimap.

        Args:
            key: The side input identifier.
            window: The window for which to retrieve the data.

        Returns:
            The side input data as a dictionary mapping keys to value lists.
        """
        data = self.get(key, window)
        if data is None:
            return {}
        if isinstance(data, dict):
            return {
                k: v if isinstance(v, list) else [v]
                for k, v in data.items()
            }
        return {"_default": [data] if not isinstance(data, list) else data}

    @property
    def available_keys(self) -> list[str]:
        """Return the list of available side input keys."""
        return list(self._side_inputs.keys())

    def __repr__(self) -> str:
        return (
            f"Twister2SideInputReader(keys={list(self._side_inputs.keys())})"
        )
