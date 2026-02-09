"""Twister2 batch pipeline runner implementation.

This module implements the ``Twister2Runner`` which orchestrates the end-to-end
execution of an Apache Beam batch pipeline on the Twister2 HPC framework.  The
runner performs the following steps:

1. Apply transform overrides for SplittableDoFn decomposition.
2. Translate the Beam pipeline into a Twister2 TSet DAG.
3. Package classpath dependencies into a ZIP archive.
4. Submit the job to either a local or remote Twister2 cluster.
5. Return a ``Twister2PipelineResult`` with the terminal state.

Reference:
    runners/twister2/src/main/java/org/apache/beam/runners/twister2/Twister2Runner.java
"""

from __future__ import annotations

import logging
from typing import Any

from src.runner.pipeline_options import Twister2PipelineOptions
from src.runner.pipeline_result import PipelineState, Twister2PipelineResult
from src.translation.execution_environment import Twister2PipelineExecutionEnvironment
from src.utils.classpath_packager import ClasspathPackager

logger = logging.getLogger(__name__)


class Twister2Runner:
    """Execute a Beam batch pipeline on Twister2.

    This runner translates Beam transforms into Twister2 TSet operations,
    packages the classpath for cluster distribution, and submits the job for
    execution.

    Args:
        options: Pipeline configuration specifying cluster type, resources,
            and Twister2 environment settings.

    Example::

        options = Twister2PipelineOptions(
            job_name="word-count",
            parallelism=4,
            cluster_type="standalone",
        )
        runner = Twister2Runner(options)
        result = runner.run(pipeline)
        print(result.state)  # PipelineState.DONE
    """

    # Constants matching the Java source for config map keys
    SIDE_INPUTS_KEY = "sideInputs"
    LEAVES_KEY = "leaves"
    GRAPH_KEY = "graph"

    def __init__(self, options: Twister2PipelineOptions) -> None:
        options.validate()
        self.options = options
        logger.info(
            "Twister2Runner initialized with cluster_type=%s, parallelism=%d",
            options.cluster_type,
            options.parallelism,
        )

    @classmethod
    def from_options(cls, options: Twister2PipelineOptions) -> "Twister2Runner":
        """Create a Twister2Runner from pipeline options.

        This mirrors the Java ``Twister2Runner.fromOptions()`` factory method
        which validates the options and constructs the runner instance.

        Args:
            options: Twister2-specific pipeline options.

        Returns:
            A configured ``Twister2Runner`` instance.
        """
        return cls(options)

    def run(self, pipeline: dict[str, Any]) -> Twister2PipelineResult:
        """Execute the full Twister2 batch pipeline workflow.

        This method performs all six workflow steps:

        1. **Pipeline Configuration** - Validate and prepare options.
        2. **Transform Override Application** - Apply SplittableDoFn overrides.
        3. **Pipeline Translation** - Convert Beam transforms to TSet DAG.
        4. **Classpath Packaging** - ZIP dependencies for cluster deployment.
        5. **Job Submission** - Submit to local or remote Twister2 cluster.
        6. **Result Collection** - Return terminal pipeline state.

        Args:
            pipeline: Dictionary representing the Beam pipeline with keys:
                - ``transforms``: List of transform specifications.
                - ``options``: Additional pipeline options.

        Returns:
            A ``Twister2PipelineResult`` wrapping the terminal job state.

        Raises:
            RuntimeError: If the pipeline fails during execution.
        """
        logger.info("Starting Twister2 batch pipeline execution.")

        # Step 1: Pipeline Configuration
        logger.info("Step 1/6: Pipeline configuration validated.")
        self.options.validate()

        # Step 2: Transform Override Application
        logger.info("Step 2/6: Applying transform overrides.")
        pipeline = self._apply_transform_overrides(pipeline)

        # Step 3: Pipeline Translation
        logger.info("Step 3/6: Translating pipeline to Twister2 TSet DAG.")
        env = Twister2PipelineExecutionEnvironment(self.options)
        translation_result = env.translate(pipeline)

        # Step 4: Classpath Packaging
        logger.info("Step 4/6: Packaging classpath dependencies.")
        packager = ClasspathPackager(self.options)
        zip_path = packager.package_dependencies()
        if zip_path:
            self.options.job_file_zip = zip_path

        # Step 5: Job Submission
        logger.info("Step 5/6: Submitting job to Twister2.")
        job_state = self._submit_job(translation_result)

        # Step 6: Result Collection
        logger.info("Step 6/6: Collecting pipeline result.")
        result = Twister2PipelineResult(state=job_state)
        logger.info("Pipeline completed with state: %s", result.state.value)
        return result

    def _apply_transform_overrides(
        self, pipeline: dict[str, Any]
    ) -> dict[str, Any]:
        """Apply transform overrides for SplittableDoFn decomposition.

        In the Java implementation, ``Twister2Runner.getDefaultOverrides()``
        applies ``SplittableParDo.OverrideFactory`` and
        ``SplittableParDoNaiveBounded.OverrideFactory`` to decompose
        splittable transforms into primitives that the batch translator
        can handle.

        Args:
            pipeline: The pipeline specification dictionary.

        Returns:
            The pipeline with overrides applied.
        """
        transforms = pipeline.get("transforms", [])
        overridden = []

        for transform in transforms:
            transform_type = transform.get("type", "")

            # Decompose SplittableParDo into bounded read primitives
            if transform_type == "SplittableParDo":
                logger.debug(
                    "Applying SplittableParDo override for: %s",
                    transform.get("name", "unknown"),
                )
                overridden.append(
                    {
                        **transform,
                        "type": "ParDo",
                        "override_applied": "SplittableParDo.OverrideFactory",
                    }
                )
            elif transform_type == "SplittableProcessKeyed":
                logger.debug(
                    "Applying SplittableParDoNaiveBounded override for: %s",
                    transform.get("name", "unknown"),
                )
                overridden.append(
                    {
                        **transform,
                        "type": "ParDo",
                        "override_applied": "SplittableParDoNaiveBounded.OverrideFactory",
                    }
                )
            else:
                overridden.append(transform)

        pipeline["transforms"] = overridden
        logger.info(
            "Applied overrides to %d/%d transforms.",
            sum(1 for t in overridden if "override_applied" in t),
            len(transforms),
        )
        return pipeline

    def _submit_job(
        self, translation_result: dict[str, Any]
    ) -> PipelineState:
        """Submit the translated pipeline to the Twister2 runtime.

        In the Java implementation, submission goes through either
        ``LocalSubmitter.submitJob()`` for local mode or
        ``Twister2Submitter.submitJob()`` for cluster mode.  The submitted
        ``Twister2Job`` includes the ``BeamBatchWorker`` class, resource
        configuration, and the serialized TSet DAG.

        Args:
            translation_result: The translated TSet DAG and metadata from
                the pipeline translation step.

        Returns:
            The terminal pipeline state.
        """
        job_config = {
            self.SIDE_INPUTS_KEY: translation_result.get("side_inputs", {}),
            self.LEAVES_KEY: translation_result.get("leaves", set()),
            self.GRAPH_KEY: translation_result.get("tset_graph"),
        }

        if self.options.is_local_mode():
            logger.info(
                "Using LocalSubmitter for local mode execution "
                "(job_name=%s, workers=1).",
                self.options.job_name,
            )
            return self._local_submit(job_config)
        else:
            logger.info(
                "Using Twister2Submitter for cluster mode execution "
                "(job_name=%s, workers=%d, cluster=%s).",
                self.options.job_name,
                self.options.parallelism,
                self.options.cluster_type,
            )
            return self._cluster_submit(job_config)

    def _local_submit(self, job_config: dict[str, Any]) -> PipelineState:
        """Simulate local job submission via LocalSubmitter.

        In the actual Java implementation, ``LocalSubmitter.submitJob()``
        runs the ``BeamBatchWorker`` in-process.  This Python implementation
        demonstrates the workflow by simulating the execution.

        Args:
            job_config: Configuration map containing side inputs, leaves,
                and the TSet graph.

        Returns:
            The terminal pipeline state after execution.
        """
        from src.translation.functions.batch_worker import BeamBatchWorker

        worker = BeamBatchWorker()
        try:
            worker.execute(job_config)
            return PipelineState.DONE
        except Exception as exc:
            logger.error("Local pipeline execution failed: %s", exc)
            return PipelineState.FAILED

    def _cluster_submit(self, job_config: dict[str, Any]) -> PipelineState:
        """Simulate cluster job submission via Twister2Submitter.

        In the actual Java implementation, ``Twister2Submitter.submitJob()``
        deploys the ``BeamBatchWorker`` to the configured cluster manager
        (standalone, Kubernetes, Mesos, Nomad, or Slurm).

        Args:
            job_config: Configuration map containing side inputs, leaves,
                and the TSet graph.

        Returns:
            The terminal pipeline state after execution.
        """
        logger.info(
            "Cluster submission would deploy BeamBatchWorker to %s cluster "
            "at twister2_home=%s with %d workers (%d CPUs, %d MB RAM each).",
            self.options.cluster_type,
            self.options.twister2_home,
            self.options.parallelism,
            self.options.worker_cpus,
            self.options.ram_megabytes,
        )

        from src.translation.functions.batch_worker import BeamBatchWorker

        worker = BeamBatchWorker()
        try:
            worker.execute(job_config)
            return PipelineState.DONE
        except Exception as exc:
            logger.error("Cluster pipeline execution failed: %s", exc)
            return PipelineState.FAILED
