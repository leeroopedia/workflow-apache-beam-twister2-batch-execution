"""DoFn compute function for Twister2 TSet execution.

Bridges Beam DoFn execution with the Twister2 TSet compute model.  The
``DoFnFunction`` manages the complete DoFn lifecycle (setup, start_bundle,
process_element, finish_bundle, teardown) and handles side input access,
output tagging, and windowed value processing.

In the Java implementation, ``DoFnFunction`` implements
``ComputeCollectorFunc<RawUnionValue, Iterator<WindowedValue<InputT>>>``
and is the core compute function used by ``ParDoMultiOutputTranslatorBatch``.

Reference:
    runners/twister2/src/main/java/org/apache/beam/runners/twister2/translators/
        functions/DoFnFunction.java
"""

from __future__ import annotations

import logging
from typing import Any, Callable, Iterator

logger = logging.getLogger(__name__)


class WindowedValue:
    """Represents a value within a Beam window context.

    Attributes:
        value: The actual data element.
        timestamp: The element timestamp (epoch seconds).
        windows: List of windows the element belongs to.
        pane_info: Pane information for triggering.
    """

    def __init__(
        self,
        value: Any,
        timestamp: float = 0.0,
        windows: list[str] | None = None,
        pane_info: str = "ON_TIME",
    ) -> None:
        self.value = value
        self.timestamp = timestamp
        self.windows = windows or ["GlobalWindow"]
        self.pane_info = pane_info

    def __repr__(self) -> str:
        return (
            f"WindowedValue(value={self.value!r}, "
            f"timestamp={self.timestamp}, "
            f"windows={self.windows})"
        )


class DoFnFunction:
    """Execute a Beam DoFn within the Twister2 TSet compute model.

    This class wraps a user-defined ``DoFn`` (represented here as a callable)
    and executes it according to the Beam DoFn lifecycle contract.  In the
    Java implementation, this class handles:

    - Deserialization of the DoFn, coders, and windowing strategy.
    - Side input access via ``Twister2SideInputReader``.
    - Output routing through ``RawUnionValue`` for multi-output ParDo.
    - DoFnRunner management via ``SimpleDoFnRunner``.

    Args:
        dofn: The user-defined processing function.
        output_tags: List of output tag names (first is the main output).
        side_input_keys: Keys for side inputs this DoFn requires.
        windowing_strategy: The windowing strategy name.
    """

    def __init__(
        self,
        dofn: Callable[..., Any],
        output_tags: list[str] | None = None,
        side_input_keys: list[str] | None = None,
        windowing_strategy: str = "GlobalWindows",
    ) -> None:
        self.dofn = dofn
        self.output_tags = output_tags or ["main"]
        self.side_input_keys = side_input_keys or []
        self.windowing_strategy = windowing_strategy
        self._is_setup = False

    def setup(self) -> None:
        """Initialize the DoFn (called once per worker).

        In the Java implementation, this is called during ``prepare()``
        at ``DoFnFunction.java:L163-183``.
        """
        logger.debug("DoFnFunction.setup() - initializing DoFn.")
        self._is_setup = True

    def start_bundle(self) -> None:
        """Signal the start of a new processing bundle."""
        logger.debug("DoFnFunction.start_bundle()")

    def process(
        self,
        elements: Iterator[WindowedValue],
        side_inputs: dict[str, Any] | None = None,
    ) -> list[tuple[str, Any]]:
        """Process a batch of windowed elements through the DoFn.

        This mirrors the ``compute()`` method at ``DoFnFunction.java:L186-205``
        which iterates over input elements and processes them via the
        DoFnRunner.

        Args:
            elements: Iterator of windowed input elements.
            side_inputs: Mapping of side input keys to their materialized data.

        Returns:
            List of ``(output_tag, value)`` tuples representing the output
            elements routed to their respective output tags.
        """
        if not self._is_setup:
            self.setup()

        self.start_bundle()
        outputs: list[tuple[str, Any]] = []

        for windowed_value in elements:
            try:
                result = self.dofn(windowed_value.value, side_inputs or {})
                if isinstance(result, dict):
                    # Multi-output: dict maps tag -> values
                    for tag, values in result.items():
                        if isinstance(values, (list, tuple)):
                            for v in values:
                                outputs.append((tag, v))
                        else:
                            outputs.append((tag, values))
                elif isinstance(result, (list, tuple)):
                    for v in result:
                        outputs.append((self.output_tags[0], v))
                elif result is not None:
                    outputs.append((self.output_tags[0], result))
            except Exception as exc:
                logger.error(
                    "Error processing element %r: %s", windowed_value, exc
                )
                raise

        self.finish_bundle()
        return outputs

    def finish_bundle(self) -> None:
        """Signal the end of the current processing bundle."""
        logger.debug("DoFnFunction.finish_bundle()")

    def teardown(self) -> None:
        """Clean up DoFn resources (called once per worker).

        In the Java implementation, teardown happens via the
        ``DoFnRunner.finishBundle()`` and ``DoFn.teardown()`` lifecycle.
        """
        logger.debug("DoFnFunction.teardown()")
        self._is_setup = False

    def get_side_input_keys(self) -> list[str]:
        """Return the side input keys this DoFn requires.

        Used by ``BeamBatchWorker.addInputs()`` to wire up cached
        side input TSets to the ComputeTSet.
        """
        return self.side_input_keys
