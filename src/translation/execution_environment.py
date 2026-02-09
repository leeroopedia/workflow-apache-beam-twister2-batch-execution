"""Pipeline-to-TSet translation orchestrator.

Manages the translation of a Beam pipeline into a Twister2 TSet DAG by
detecting the execution mode (batch vs. streaming) and delegating to the
appropriate pipeline translator.

Reference:
    runners/twister2/src/main/java/org/apache/beam/runners/twister2/
        Twister2PipelineExecutionEnvironment.java
"""

from __future__ import annotations

import logging
from typing import Any

from src.runner.pipeline_options import Twister2PipelineOptions
from src.translation.pipeline_translator import Twister2BatchPipelineTranslator

logger = logging.getLogger(__name__)


class Twister2PipelineExecutionEnvironment:
    """Orchestrate the translation of a Beam pipeline to a Twister2 TSet graph.

    The execution environment first checks whether the pipeline contains any
    unbounded ``PCollection`` (which would indicate streaming).  Since the
    Twister2 runner only supports batch execution, unbounded collections cause
    an ``UnsupportedOperationError``.

    For batch pipelines, the environment creates a
    ``Twister2BatchPipelineTranslator`` and delegates the visitor-based
    translation of each transform.

    Args:
        options: The Twister2 pipeline configuration.
    """

    def __init__(self, options: Twister2PipelineOptions) -> None:
        self.options = options
        self._side_inputs: dict[str, Any] = {}
        self._leaves: set[str] = set()
        self._tset_graph: dict[str, Any] = {}

    def translate(self, pipeline: dict[str, Any]) -> dict[str, Any]:
        """Translate the pipeline into a Twister2 TSet DAG.

        Mirrors the Java ``translate(Pipeline pipeline)`` method which:
        1. Checks for unbounded PCollections (streaming detection).
        2. Creates the appropriate translator and translation context.
        3. Traverses the pipeline topologically, translating each transform.

        Args:
            pipeline: The pipeline specification with transform overrides
                already applied.

        Returns:
            A dictionary containing:
                - ``tset_graph``: The translated TSet DAG.
                - ``side_inputs``: Mapping of side input names to TSet IDs.
                - ``leaves``: Set of leaf TSet IDs that produce final output.

        Raises:
            UnsupportedOperationError: If the pipeline contains unbounded
                PCollections (streaming is not supported).
        """
        # Detect streaming mode
        if self._detect_streaming(pipeline):
            raise UnsupportedOperationError(
                "Streaming is not supported by the Twister2 Runner. "
                "All PCollections must be bounded."
            )

        logger.info("Translating batch pipeline to Twister2 TSet DAG.")

        translator = Twister2BatchPipelineTranslator(self.options)
        result = translator.translate(pipeline)

        self._side_inputs = result.get("side_inputs", {})
        self._leaves = result.get("leaves", set())
        self._tset_graph = result.get("tset_graph", {})

        logger.info(
            "Translation complete: %d TSet nodes, %d side inputs, %d leaves.",
            len(self._tset_graph.get("nodes", [])),
            len(self._side_inputs),
            len(self._leaves),
        )
        return result

    def get_side_inputs(self) -> dict[str, Any]:
        """Return the side input mapping from the translation."""
        return self._side_inputs

    def get_leaves(self) -> set[str]:
        """Return the set of leaf TSet IDs."""
        return self._leaves

    def get_tset_graph(self) -> dict[str, Any]:
        """Return the translated TSet graph."""
        return self._tset_graph

    @staticmethod
    def _detect_streaming(pipeline: dict[str, Any]) -> bool:
        """Check if the pipeline contains any unbounded PCollections.

        In the Java implementation, ``TranslationModeDetector`` is a
        ``Pipeline.PipelineVisitor`` that inspects each ``PValue`` and flags
        the pipeline as streaming when it encounters an unbounded
        ``PCollection``.

        Args:
            pipeline: The pipeline specification dictionary.

        Returns:
            ``True`` if any transform produces unbounded output.
        """
        for transform in pipeline.get("transforms", []):
            if transform.get("bounded") == "UNBOUNDED":
                logger.info(
                    "Found unbounded PCollection in transform '%s'. "
                    "Switching to streaming detection.",
                    transform.get("name", "unknown"),
                )
                return True
        return False


class UnsupportedOperationError(Exception):
    """Raised when an unsupported operation is attempted."""
