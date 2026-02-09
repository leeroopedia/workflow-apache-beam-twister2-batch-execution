"""Batch transform translators for each supported Beam primitive.

Each translator function converts a Beam transform specification into a
Twister2 TSet node descriptor.  These mirror the Java batch translator
classes:

- ``ImpulseTranslatorBatch``
- ``ReadSourceTranslatorBatch``
- ``ParDoMultiOutputTranslatorBatch``
- ``GroupByKeyTranslatorBatch``
- ``FlattenTranslatorBatch``
- ``PCollectionViewTranslatorBatch``
- ``AssignWindowTranslatorBatch``

Reference:
    runners/twister2/src/main/java/org/apache/beam/runners/twister2/translators/batch/
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def translate_impulse(
    transform: dict[str, Any], context: dict[str, Any]
) -> dict[str, Any]:
    """Translate an Impulse transform to a Twister2 source TSet.

    Impulse produces a single empty byte array element, used as the
    starting point for pipelines that use ``Create`` or ``Impulse``.

    Args:
        transform: The impulse transform specification.
        context: The translation context.

    Returns:
        TSet node descriptor.
    """
    name = transform.get("name", "Impulse")
    logger.debug("Translating Impulse transform: %s", name)
    return {
        "id": f"impulse_{name}",
        "tset_type": "SourceTSet",
        "config": {"produces": "byte[]", "element_count": 1},
        "input_ids": [],
        "side_input_map": {},
    }


def translate_read_source(
    transform: dict[str, Any], context: dict[str, Any]
) -> dict[str, Any]:
    """Translate a Read transform to a Twister2BoundedSource TSet.

    In the Java implementation, ``ReadSourceTranslatorBatch`` wraps the
    Beam ``BoundedSource`` into a ``Twister2BoundedSource`` and creates
    a Twister2 source TSet that handles splitting and parallel reading.

    Args:
        transform: The read transform specification with ``source`` config.
        context: The translation context.

    Returns:
        TSet node descriptor.
    """
    name = transform.get("name", "Read")
    source_config = transform.get("source", {})
    logger.debug("Translating Read transform: %s", name)
    return {
        "id": f"read_{name}",
        "tset_type": "SourceTSet",
        "config": {
            "wrapper": "Twister2BoundedSource",
            "source_class": source_config.get("class", "BoundedSource"),
            "split_bundle_size": source_config.get("bundle_size", 64 * 1024 * 1024),
        },
        "input_ids": [],
        "side_input_map": {},
    }


def translate_par_do(
    transform: dict[str, Any], context: dict[str, Any]
) -> dict[str, Any]:
    """Translate a ParDo transform to a Twister2 ComputeTSet with DoFnFunction.

    ``ParDoMultiOutputTranslatorBatch`` creates a ``ComputeTSet`` that
    uses ``DoFnFunction`` as the compute function.  ``DoFnFunction``
    manages the full DoFn lifecycle: setup, start_bundle, process_element,
    finish_bundle, and teardown.

    Side inputs are registered and will be resolved during execution by
    the ``BeamBatchWorker``.

    Args:
        transform: The ParDo transform specification with ``fn``,
            ``side_inputs``, and ``outputs`` configuration.
        context: The translation context.

    Returns:
        TSet node descriptor.
    """
    name = transform.get("name", "ParDo")
    fn_config = transform.get("fn", {})
    side_input_keys = transform.get("side_inputs", [])
    outputs = transform.get("outputs", ["main"])
    inputs = transform.get("inputs", [])

    side_input_map = {}
    for si_key in side_input_keys:
        si_id = f"side_input_{si_key}"
        side_input_map[si_key] = si_id

    logger.debug(
        "Translating ParDo transform: %s (fn=%s, outputs=%d, side_inputs=%d)",
        name,
        fn_config.get("class", "DoFn"),
        len(outputs),
        len(side_input_keys),
    )

    return {
        "id": f"pardo_{name}",
        "tset_type": "ComputeTSet",
        "config": {
            "compute_func": "DoFnFunction",
            "dofn_class": fn_config.get("class", "DoFn"),
            "output_tags": outputs,
            "side_input_keys": side_input_keys,
            "serialization": "ElemToBytesFunction / ByteToElemFunction",
        },
        "input_ids": [f"read_{inp}" if not inp.startswith(("pardo_", "gbk_", "flatten_", "impulse_", "read_", "window_", "view_")) else inp for inp in inputs],
        "side_input_map": side_input_map,
    }


def translate_group_by_key(
    transform: dict[str, Any], context: dict[str, Any]
) -> dict[str, Any]:
    """Translate a GroupByKey transform to a keyed gather + window reduce.

    ``GroupByKeyTranslatorBatch`` uses ``keyedGather()`` on the input TSet
    followed by a ``GroupByWindowFunction`` that performs window-aware
    aggregation via Beam's ``ReduceFnRunner``.

    Args:
        transform: The GroupByKey transform specification.
        context: The translation context.

    Returns:
        TSet node descriptor.
    """
    name = transform.get("name", "GroupByKey")
    inputs = transform.get("inputs", [])
    logger.debug("Translating GroupByKey transform: %s", name)
    return {
        "id": f"gbk_{name}",
        "tset_type": "KeyedGatherTSet",
        "config": {
            "reduce_func": "GroupByWindowFunction",
            "windowing_strategy": transform.get("windowing_strategy", "GlobalWindows"),
            "uses_reduce_fn_runner": True,
        },
        "input_ids": inputs,
        "side_input_map": {},
    }


def translate_flatten(
    transform: dict[str, Any], context: dict[str, Any]
) -> dict[str, Any]:
    """Translate a Flatten transform to a TSet union operation.

    ``FlattenTranslatorBatch`` unions multiple input TSets into a single
    output TSet.

    Args:
        transform: The Flatten transform specification.
        context: The translation context.

    Returns:
        TSet node descriptor.
    """
    name = transform.get("name", "Flatten")
    inputs = transform.get("inputs", [])
    logger.debug("Translating Flatten transform: %s (inputs=%d)", name, len(inputs))
    return {
        "id": f"flatten_{name}",
        "tset_type": "UnionTSet",
        "config": {"input_count": len(inputs)},
        "input_ids": inputs,
        "side_input_map": {},
    }


def translate_create_view(
    transform: dict[str, Any], context: dict[str, Any]
) -> dict[str, Any]:
    """Translate a CreateView transform for side input materialization.

    ``PCollectionViewTranslatorBatch`` creates a TSet that materializes
    a ``PCollectionView`` for access as a side input during ParDo
    execution.

    Args:
        transform: The CreateView transform specification.
        context: The translation context.

    Returns:
        TSet node descriptor.
    """
    name = transform.get("name", "CreateView")
    view_type = transform.get("view_type", "iterable")
    inputs = transform.get("inputs", [])
    logger.debug("Translating CreateView transform: %s (type=%s)", name, view_type)
    return {
        "id": f"view_{name}",
        "tset_type": "CachedTSet",
        "config": {
            "view_type": view_type,
            "materialization": "multimap" if view_type == "map" else "iterable",
        },
        "input_ids": inputs,
        "side_input_map": {},
    }


def translate_assign_windows(
    transform: dict[str, Any], context: dict[str, Any]
) -> dict[str, Any]:
    """Translate a Window.into transform for window assignment.

    ``AssignWindowTranslatorBatch`` applies a ``WindowFn`` to each element
    to assign it to one or more windows.

    Args:
        transform: The Window transform specification.
        context: The translation context.

    Returns:
        TSet node descriptor.
    """
    name = transform.get("name", "Window")
    window_fn = transform.get("window_fn", "GlobalWindows")
    inputs = transform.get("inputs", [])
    logger.debug("Translating Window transform: %s (fn=%s)", name, window_fn)
    return {
        "id": f"window_{name}",
        "tset_type": "ComputeTSet",
        "config": {
            "compute_func": "AssignWindowsFunction",
            "window_fn": window_fn,
        },
        "input_ids": inputs,
        "side_input_map": {},
    }
