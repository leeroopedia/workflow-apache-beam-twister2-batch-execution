"""Pipeline result wrapper for Twister2 batch execution.

Maps Twister2 job states to Beam pipeline result states, matching the Java
``Twister2PipelineResult`` implementation which implements ``PipelineResult``.

Reference:
    runners/twister2/src/main/java/org/apache/beam/runners/twister2/Twister2PipelineResult.java
"""

from __future__ import annotations

import enum
import logging

logger = logging.getLogger(__name__)


class PipelineState(enum.Enum):
    """Pipeline execution states mirroring ``PipelineResult.State`` from Beam.

    The Twister2 runner maps Twister2 job states (RUNNING, COMPLETED, FAILED)
    to these Beam-compatible states.
    """

    RUNNING = "RUNNING"
    DONE = "DONE"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    UNKNOWN = "UNKNOWN"


class Twister2PipelineResult:
    """Wraps the terminal state of a Twister2 batch pipeline execution.

    This mirrors the Java ``Twister2PipelineResult`` class which maps
    ``Twister2JobState`` enum values to ``PipelineResult.State``.

    Note:
        The Twister2 runner does not currently support metrics collection.
        Calling ``metrics()`` raises ``UnsupportedOperationException`` in the
        Java implementation.

    Args:
        state: The terminal pipeline execution state.
    """

    def __init__(self, state: PipelineState) -> None:
        self.state = state

    def get_state(self) -> PipelineState:
        """Return the current pipeline state."""
        return self.state

    def wait_until_finish(self) -> PipelineState:
        """Wait for the pipeline to reach a terminal state.

        The Twister2 runner executes synchronously, so this method returns
        the stored state immediately --- matching the Java implementation
        where ``waitUntilFinish()`` simply returns the pre-computed state.

        Returns:
            The terminal pipeline state.
        """
        return self.state

    def cancel(self) -> PipelineState:
        """Attempt to cancel the pipeline.

        Raises:
            NotImplementedError: Always, as cancellation is not supported
                by the Twister2 runner.
        """
        raise NotImplementedError(
            "Cancel is not supported by the Twister2 runner."
        )

    def metrics(self) -> None:
        """Retrieve pipeline metrics.

        Raises:
            NotImplementedError: Always, as metrics are not supported
                by the Twister2 runner.
        """
        raise NotImplementedError(
            "Metrics are not supported by the Twister2 runner."
        )

    @staticmethod
    def from_twister2_state(twister2_state: str) -> "Twister2PipelineResult":
        """Create a result from a Twister2 job state string.

        Maps Twister2 states to Beam states:
        - ``RUNNING`` -> ``PipelineState.RUNNING``
        - ``COMPLETED`` -> ``PipelineState.DONE``
        - ``FAILED`` -> ``PipelineState.FAILED``
        - Anything else -> ``PipelineState.FAILED``

        Args:
            twister2_state: The Twister2 job state string.

        Returns:
            A ``Twister2PipelineResult`` with the mapped state.
        """
        state_map = {
            "RUNNING": PipelineState.RUNNING,
            "COMPLETED": PipelineState.DONE,
            "FAILED": PipelineState.FAILED,
        }
        state = state_map.get(twister2_state.upper(), PipelineState.FAILED)
        return Twister2PipelineResult(state=state)

    def __repr__(self) -> str:
        return f"Twister2PipelineResult(state={self.state.value})"
