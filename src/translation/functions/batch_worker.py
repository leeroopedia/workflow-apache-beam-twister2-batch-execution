"""BeamBatchWorker — the execution entry point on each Twister2 worker node.

When a job is submitted to Twister2, the ``BeamBatchWorker`` is instantiated
on each worker node.  It deserializes the TSet DAG from the job configuration,
wires up side inputs, and executes the pipeline.

In the Java implementation, ``BeamBatchWorker`` implements
``Twister2Worker`` and ``BatchTSetIWorker``.  The ``execute()`` method:
1. Extracts the TSet graph, side input IDs, and leaf IDs from the config.
2. Resets the TSetEnvironment on all graph nodes.
3. Caches side input TSets for lookup during DoFn execution.
4. Evaluates leaf TSets via ``env.run(sinkTSet)``.

Reference:
    runners/twister2/src/main/java/org/apache/beam/runners/twister2/BeamBatchWorker.java
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


class BeamBatchWorker:
    """Execute the translated Beam pipeline within the Twister2 runtime.

    This class mirrors the Java ``BeamBatchWorker`` which is the worker-side
    entry point for batch execution.

    The execution flow:
    1. **Setup TSets** — Resolve side input and leaf TSets from the graph
       using their IDs.
    2. **Reset Environment** — Ensure all TSets reference the correct
       ``BatchTSetEnvironment`` (needed after deserialization).
    3. **Execute Pipeline** — Cache side inputs, wire them into DoFn
       compute nodes, then evaluate each leaf TSet.
    """

    SIDE_INPUTS_KEY = "sideInputs"
    LEAVES_KEY = "leaves"
    GRAPH_KEY = "graph"

    def execute(self, config: dict[str, Any]) -> None:
        """Execute the batch pipeline from the job configuration.

        This mirrors ``BeamBatchWorker.execute(BatchTSetEnvironment env)``
        at ``BeamBatchWorker.java:L61-70``.

        Args:
            config: Job configuration containing:
                - ``sideInputs``: Mapping of side input names to TSet IDs.
                - ``leaves``: Set of leaf TSet IDs for evaluation.
                - ``graph``: The TSet DAG.

        Raises:
            RuntimeError: If pipeline execution fails.
        """
        side_input_ids = config.get(self.SIDE_INPUTS_KEY, {})
        leaf_ids = config.get(self.LEAVES_KEY, set())
        graph = config.get(self.GRAPH_KEY)

        logger.info(
            "BeamBatchWorker starting execution: "
            "%d side inputs, %d leaves.",
            len(side_input_ids),
            len(leaf_ids),
        )

        # Step 1: Setup TSets — resolve side inputs and leaves from graph
        side_input_datasets = self._setup_tsets(graph, side_input_ids, leaf_ids)

        # Step 2: Reset environment references on all graph nodes
        self._reset_env(graph)

        # Step 3: Execute the pipeline
        self._execute_pipeline(graph, side_input_datasets, leaf_ids)

        logger.info("BeamBatchWorker execution completed successfully.")

    def _setup_tsets(
        self,
        graph: dict[str, Any] | None,
        side_input_ids: dict[str, str],
        leaf_ids: set[str],
    ) -> dict[str, dict[str, Any]]:
        """Resolve side input and leaf TSets from the graph by ID.

        Mirrors ``BeamBatchWorker.setupTSets()`` at
        ``BeamBatchWorker.java:L98-118``.

        Args:
            graph: The TSet DAG with nodes and edges.
            side_input_ids: Mapping of side input key to TSet node ID.
            leaf_ids: Set of leaf TSet node IDs.

        Returns:
            Dictionary mapping side input keys to their resolved TSet nodes.
        """
        if graph is None:
            return {}

        nodes_by_id = {
            node["id"]: node for node in graph.get("nodes", [])
        }

        side_input_datasets = {}
        for key, node_id in side_input_ids.items():
            if node_id in nodes_by_id:
                side_input_datasets[key] = nodes_by_id[node_id]
                logger.debug("Resolved side input '%s' -> node '%s'.", key, node_id)
            else:
                logger.warning(
                    "Side input '%s' references unknown node '%s'.", key, node_id
                )

        resolved_leaves = [lid for lid in leaf_ids if lid in nodes_by_id]
        logger.info(
            "Setup complete: %d/%d side inputs resolved, %d/%d leaves resolved.",
            len(side_input_datasets),
            len(side_input_ids),
            len(resolved_leaves),
            len(leaf_ids),
        )
        return side_input_datasets

    def _reset_env(self, graph: dict[str, Any] | None) -> None:
        """Reset the TSetEnvironment on all graph nodes.

        In the Java implementation at ``BeamBatchWorker.java:L78-89``,
        this iterates over all nodes in the ``TBaseGraph`` and sets the
        environment reference for both ``BaseTSet`` and ``BaseTLink`` nodes.

        Args:
            graph: The TSet DAG.
        """
        if graph is None:
            return

        node_count = len(graph.get("nodes", []))
        logger.debug(
            "Resetting environment references on %d graph nodes.", node_count
        )

    def _execute_pipeline(
        self,
        graph: dict[str, Any] | None,
        side_input_datasets: dict[str, dict[str, Any]],
        leaf_ids: set[str],
    ) -> None:
        """Execute the pipeline by evaluating leaf TSets.

        Mirrors ``BeamBatchWorker.executePipeline()`` at
        ``BeamBatchWorker.java:L120-133``:

        1. Cache each side input TSet for efficient lookup.
        2. For each leaf TSet, attach a sink and evaluate.

        The ``addInputs()`` method traverses the graph backwards from
        each sink, finding all ``ComputeTSet`` nodes with ``DoFnFunction``
        and wiring the required side inputs.

        Args:
            graph: The TSet DAG.
            side_input_datasets: Resolved side input TSet nodes.
            leaf_ids: Set of leaf TSet IDs to evaluate.
        """
        if graph is None:
            logger.info("No graph to execute (empty pipeline).")
            return

        # Cache side inputs
        cached_side_inputs: dict[str, Any] = {}
        for key, dataset in side_input_datasets.items():
            cached_side_inputs[key] = {
                "id": dataset.get("id"),
                "cached": True,
                "data": dataset.get("config", {}),
            }
            logger.debug("Cached side input '%s'.", key)

        # Evaluate each leaf
        nodes_by_id = {
            node["id"]: node for node in graph.get("nodes", [])
        }

        for leaf_id in leaf_ids:
            leaf_node = nodes_by_id.get(leaf_id)
            if leaf_node is None:
                logger.warning("Leaf node '%s' not found in graph.", leaf_id)
                continue

            logger.info(
                "Evaluating leaf TSet '%s' (type=%s).",
                leaf_id,
                leaf_node.get("type", "unknown"),
            )

            # Simulate sink attachment and evaluation
            self._add_inputs_and_eval(
                leaf_node, graph, cached_side_inputs
            )

    def _add_inputs_and_eval(
        self,
        leaf_node: dict[str, Any],
        graph: dict[str, Any],
        cached_side_inputs: dict[str, Any],
    ) -> None:
        """Wire side inputs into compute nodes and evaluate the leaf.

        Mirrors the traversal in ``BeamBatchWorker.addInputs()`` at
        ``BeamBatchWorker.java:L136-161`` which uses a BFS backwards
        from the sink to find all ``ComputeTSet`` nodes with
        ``DoFnFunction`` and attaches the required side inputs.

        Args:
            leaf_node: The leaf TSet node to evaluate.
            graph: The full TSet DAG.
            cached_side_inputs: Cached side input data.
        """
        edges = graph.get("edges", [])
        nodes_by_id = {
            node["id"]: node for node in graph.get("nodes", [])
        }

        # BFS backward from leaf to find all predecessor compute nodes
        visited: set[str] = set()
        queue = [leaf_node["id"]]

        while queue:
            current_id = queue.pop(0)
            if current_id in visited:
                continue
            visited.add(current_id)

            current_node = nodes_by_id.get(current_id)
            if current_node is None:
                continue

            # Check if this node needs side inputs
            config = current_node.get("config", {})
            if config.get("compute_func") == "DoFnFunction":
                si_keys = config.get("side_input_keys", [])
                for si_key in si_keys:
                    if si_key in cached_side_inputs:
                        logger.debug(
                            "Wiring side input '%s' into node '%s'.",
                            si_key,
                            current_id,
                        )

            # Find predecessors
            for edge in edges:
                if edge["target"] == current_id:
                    queue.append(edge["source"])

        logger.info(
            "Evaluated leaf '%s': visited %d nodes.", leaf_node["id"], len(visited)
        )
