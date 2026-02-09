"""Batch pipeline translator that converts Beam transforms to Twister2 TSets.

Implements a visitor-based translation that mirrors the Java
``Twister2BatchPipelineTranslator``.  Each primitive Beam transform
(ParDo, GroupByKey, Flatten, Read, Window, Impulse, CreateView) is
dispatched to a registered ``BatchTransformTranslator`` that produces
the corresponding TSet operation.

Reference:
    runners/twister2/src/main/java/org/apache/beam/runners/twister2/translators/
        Twister2BatchPipelineTranslator.java
"""

from __future__ import annotations

import logging
from typing import Any, Callable

from src.runner.pipeline_options import Twister2PipelineOptions
from src.translation.batch.transform_translators import (
    translate_assign_windows,
    translate_create_view,
    translate_flatten,
    translate_group_by_key,
    translate_impulse,
    translate_par_do,
    translate_read_source,
)

logger = logging.getLogger(__name__)

# Map of transform URNs to translator functions, mirroring the static
# TRANSFORM_TRANSLATORS map in the Java implementation.
TRANSFORM_TRANSLATORS: dict[str, Callable[..., dict[str, Any]]] = {
    "beam:transform:impulse:v1": translate_impulse,
    "beam:transform:read:v1": translate_read_source,
    "beam:transform:pardo:v1": translate_par_do,
    "beam:transform:group_by_key:v1": translate_group_by_key,
    "beam:transform:flatten:v1": translate_flatten,
    "beam:transform:create_view:v1": translate_create_view,
    "beam:transform:window_into:v1": translate_assign_windows,
}

# Friendly names to transform URN mapping
TRANSFORM_TYPE_TO_URN: dict[str, str] = {
    "Impulse": "beam:transform:impulse:v1",
    "Read": "beam:transform:read:v1",
    "ParDo": "beam:transform:pardo:v1",
    "GroupByKey": "beam:transform:group_by_key:v1",
    "Flatten": "beam:transform:flatten:v1",
    "CreateView": "beam:transform:create_view:v1",
    "Window": "beam:transform:window_into:v1",
}


class Twister2BatchPipelineTranslator:
    """Translate a Beam batch pipeline into Twister2 TSet operations.

    The translator visits each transform in topological order and delegates
    to the appropriate batch transform translator.  This mirrors the Java
    ``Twister2BatchPipelineTranslator`` which extends
    ``Pipeline.PipelineVisitor.Defaults`` and dispatches in
    ``visitPrimitiveTransform()``.

    Args:
        options: The Twister2 pipeline options.
    """

    def __init__(self, options: Twister2PipelineOptions) -> None:
        self.options = options

    def translate(self, pipeline: dict[str, Any]) -> dict[str, Any]:
        """Translate the entire pipeline to a TSet DAG.

        Iterates over transforms in order (simulating topological traversal)
        and translates each one.

        Args:
            pipeline: The pipeline specification with transforms list.

        Returns:
            A dictionary containing:
                - ``tset_graph``: Graph with nodes and edges.
                - ``side_inputs``: Side input name-to-TSet-ID mapping.
                - ``leaves``: Set of leaf TSet IDs.

        Raises:
            ValueError: If an unsupported transform type is encountered.
        """
        transforms = pipeline.get("transforms", [])
        nodes: list[dict[str, Any]] = []
        edges: list[dict[str, str]] = []
        side_inputs: dict[str, str] = {}
        leaves: set[str] = set()
        translation_context: dict[str, Any] = {
            "nodes": nodes,
            "edges": edges,
            "side_inputs": side_inputs,
            "options": self.options,
        }

        for transform in transforms:
            self._visit_primitive_transform(transform, translation_context)

        # Identify leaf nodes (nodes that are not inputs to any other node)
        all_sources = {edge["source"] for edge in edges}
        all_targets = {edge["target"] for edge in edges}
        for node in nodes:
            node_id = node["id"]
            if node_id not in all_sources or node_id not in all_targets:
                # Leaf if it has no outgoing edges or is the final consumer
                if node_id not in all_sources:
                    leaves.add(node_id)

        if not leaves and nodes:
            # If no clear leaves, use the last node
            leaves.add(nodes[-1]["id"])

        logger.info(
            "Translated %d transforms -> %d TSet nodes, %d edges.",
            len(transforms),
            len(nodes),
            len(edges),
        )

        return {
            "tset_graph": {"nodes": nodes, "edges": edges},
            "side_inputs": side_inputs,
            "leaves": leaves,
        }

    def _visit_primitive_transform(
        self,
        transform: dict[str, Any],
        context: dict[str, Any],
    ) -> None:
        """Translate a single primitive transform.

        Looks up the registered translator for the transform type and
        delegates.  This mirrors ``visitPrimitiveTransform()`` in the Java
        implementation.

        Args:
            transform: The transform specification.
            context: The mutable translation context.

        Raises:
            ValueError: If no translator is registered for the transform type.
        """
        transform_type = transform.get("type", "")
        urn = TRANSFORM_TYPE_TO_URN.get(
            transform_type,
            transform.get("urn", ""),
        )

        translator = TRANSFORM_TRANSLATORS.get(urn)
        if translator is None:
            raise ValueError(
                f"No translator registered for transform type "
                f"'{transform_type}' (URN: {urn}). "
                f"Supported types: {list(TRANSFORM_TYPE_TO_URN.keys())}"
            )

        logger.debug(
            "Translating transform '%s' (type=%s, urn=%s).",
            transform.get("name", "unknown"),
            transform_type,
            urn,
        )
        result = translator(transform, context)

        # Add node to the graph
        node = {
            "id": result.get("id", transform.get("name", "unknown")),
            "type": transform_type,
            "tset_type": result.get("tset_type", "ComputeTSet"),
            "config": result.get("config", {}),
        }
        context["nodes"].append(node)

        # Add edges for inputs
        for input_id in result.get("input_ids", []):
            context["edges"].append(
                {"source": input_id, "target": node["id"]}
            )

        # Register side inputs
        for si_key, si_id in result.get("side_input_map", {}).items():
            context["side_inputs"][si_key] = si_id
