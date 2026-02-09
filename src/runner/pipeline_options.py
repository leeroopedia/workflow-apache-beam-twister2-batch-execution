"""Twister2-specific pipeline options for configuring batch execution.

This module defines the configuration interface for running Apache Beam batch
pipelines on the Twister2 HPC framework. It mirrors the Java interface
``Twister2PipelineOptions`` which extends ``PipelineOptions`` with cluster-type,
resource allocation, and Twister2-specific settings.

Reference:
    runners/twister2/src/main/java/org/apache/beam/runners/twister2/Twister2PipelineOptions.java
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Optional

logger = logging.getLogger(__name__)


@dataclass
class Twister2PipelineOptions:
    """Configuration for the Twister2 batch pipeline runner.

    Attributes:
        job_name: Name assigned to the submitted Twister2 job.
        parallelism: Number of parallel workers to allocate.
        cluster_type: Target cluster manager.  Supported values are
            ``standalone``, ``nomad``, ``kubernetes``, ``mesos``, and ``slurm``.
        twister2_home: Path to the Twister2 installation directory.
            If empty or ``None`` the runner uses *local mode*.
        worker_cpus: CPUs allocated per worker.
        ram_megabytes: RAM in megabytes allocated per worker.
        job_type: Packaging type for job submission (``java_zip`` or ``jar``).
        job_file_zip: Path to the packaged ZIP archive produced by the classpath
            packaging step.
        files_to_stage: Classpath entries (JAR paths) to include in the
            deployment archive.
        network_buffer_size: Network buffer size for inter-process
            communication.
        shuffle_batch_size: Batch size for shuffle operations during
            GroupByKey.
    """

    job_name: str = "beam-twister2-batch-job"
    parallelism: int = 1
    cluster_type: str = "standalone"
    twister2_home: Optional[str] = None
    worker_cpus: int = 2
    ram_megabytes: int = 2048
    job_type: str = "java_zip"
    job_file_zip: Optional[str] = None
    files_to_stage: list[str] = field(default_factory=list)
    network_buffer_size: int = 32000
    shuffle_batch_size: int = 100

    def is_local_mode(self) -> bool:
        """Return ``True`` when running in local mode (no remote cluster).

        Local mode is used when ``twister2_home`` is unset or empty, matching
        the Java implementation at ``Twister2Runner.isLocalMode()``.
        """
        return not self.twister2_home

    def validate(self) -> None:
        """Validate the option values and log warnings for common issues.

        Raises:
            ValueError: If required configuration is missing or invalid.
        """
        if self.parallelism < 1:
            raise ValueError(
                f"parallelism must be >= 1, got {self.parallelism}"
            )
        if self.worker_cpus < 1:
            raise ValueError(
                f"worker_cpus must be >= 1, got {self.worker_cpus}"
            )
        if self.ram_megabytes < 1:
            raise ValueError(
                f"ram_megabytes must be >= 1, got {self.ram_megabytes}"
            )
        if self.cluster_type not in (
            "standalone",
            "nomad",
            "kubernetes",
            "mesos",
            "slurm",
        ):
            raise ValueError(
                f"Unsupported cluster_type '{self.cluster_type}'. "
                "Must be one of: standalone, nomad, kubernetes, mesos, slurm"
            )
        if self.is_local_mode() and self.parallelism > 1:
            logger.warning(
                "Twister2 local mode only supports single worker. "
                "Parallelism will be forced to 1."
            )
            self.parallelism = 1
