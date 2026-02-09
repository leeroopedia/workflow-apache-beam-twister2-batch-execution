#!/usr/bin/env python3
"""
Run an Apache Beam batch pipeline on the Twister2 HPC framework.

This script demonstrates the complete Twister2 batch execution workflow:
1. Pipeline configuration with Twister2-specific options
2. Transform override application (SplittableDoFn decomposition)
3. Pipeline translation to Twister2 TSet DAG
4. Classpath dependency packaging
5. Job submission (local or cluster mode)
6. Result collection

Usage:
    python scripts/run_pipeline.py
    python scripts/run_pipeline.py --config config/pipeline_config.yaml
    python scripts/run_pipeline.py --parallelism 4 --cluster-type kubernetes
    python scripts/run_pipeline.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import yaml

from src.runner.pipeline_options import Twister2PipelineOptions
from src.runner.runner import Twister2Runner

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def build_sample_pipeline() -> dict:
    """Build a sample Beam batch pipeline for demonstration.

    Creates a simple word-count-style pipeline with Read, ParDo,
    GroupByKey, and ParDo transforms.

    Returns:
        Pipeline specification dictionary.
    """
    return {
        "transforms": [
            {
                "name": "ReadLines",
                "type": "Read",
                "source": {
                    "class": "TextIO.Read",
                    "bundle_size": 64 * 1024 * 1024,
                },
                "bounded": "BOUNDED",
                "inputs": [],
            },
            {
                "name": "Tokenize",
                "type": "ParDo",
                "fn": {"class": "TokenizeDoFn"},
                "inputs": ["read_ReadLines"],
                "outputs": ["main"],
                "side_inputs": [],
                "bounded": "BOUNDED",
            },
            {
                "name": "CountWords",
                "type": "GroupByKey",
                "inputs": ["pardo_Tokenize"],
                "windowing_strategy": "GlobalWindows",
                "bounded": "BOUNDED",
            },
            {
                "name": "FormatResults",
                "type": "ParDo",
                "fn": {"class": "FormatResultsFn"},
                "inputs": ["gbk_CountWords"],
                "outputs": ["main"],
                "side_inputs": [],
                "bounded": "BOUNDED",
            },
        ],
        "options": {
            "job_name": "word-count-example",
        },
    }


def load_config(config_path: str) -> dict:
    """Load pipeline configuration from a YAML file.

    Args:
        config_path: Path to the YAML configuration file.

    Returns:
        Configuration dictionary.
    """
    with open(config_path) as f:
        return yaml.safe_load(f)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default=None,
        help="Path to YAML configuration file (default: config/pipeline_config.yaml)",
    )
    parser.add_argument(
        "--job-name",
        type=str,
        default=None,
        help="Job name for the pipeline execution",
    )
    parser.add_argument(
        "--parallelism",
        type=int,
        default=None,
        help="Number of parallel workers (default: 1)",
    )
    parser.add_argument(
        "--cluster-type",
        type=str,
        choices=["standalone", "nomad", "kubernetes", "mesos", "slurm"],
        default=None,
        help="Twister2 cluster type (default: standalone)",
    )
    parser.add_argument(
        "--twister2-home",
        type=str,
        default=None,
        help="Path to Twister2 installation (empty for local mode)",
    )
    parser.add_argument(
        "--worker-cpus",
        type=int,
        default=None,
        help="CPUs per worker (default: 2)",
    )
    parser.add_argument(
        "--ram-mb",
        type=int,
        default=None,
        help="RAM in MB per worker (default: 2048)",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable debug logging",
    )
    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    # Load configuration
    config = {}
    if args.config:
        config = load_config(args.config)
    elif Path("config/pipeline_config.yaml").exists():
        config = load_config("config/pipeline_config.yaml")

    # Build options from config + CLI overrides
    runner_config = config.get("runner", {})
    cluster_config = config.get("cluster", {})
    pipeline_config = config.get("pipeline", {})

    options = Twister2PipelineOptions(
        job_name=args.job_name or pipeline_config.get("job_name", "beam-twister2-batch-job"),
        parallelism=args.parallelism or runner_config.get("parallelism", 1),
        cluster_type=args.cluster_type or cluster_config.get("type", "standalone"),
        twister2_home=args.twister2_home or cluster_config.get("twister2_home") or None,
        worker_cpus=args.worker_cpus or runner_config.get("worker_cpus", 2),
        ram_megabytes=args.ram_mb or runner_config.get("ram_megabytes", 2048),
    )

    # Build and run pipeline
    logger.info("=" * 60)
    logger.info("Apache Beam Twister2 Batch Execution")
    logger.info("=" * 60)
    logger.info("Job Name:     %s", options.job_name)
    logger.info("Parallelism:  %d", options.parallelism)
    logger.info("Cluster Type: %s", options.cluster_type)
    logger.info("Local Mode:   %s", options.is_local_mode())
    logger.info("Worker CPUs:  %d", options.worker_cpus)
    logger.info("Worker RAM:   %d MB", options.ram_megabytes)
    logger.info("=" * 60)

    pipeline = build_sample_pipeline()
    pipeline["options"]["job_name"] = options.job_name

    runner = Twister2Runner.from_options(options)
    result = runner.run(pipeline)

    logger.info("=" * 60)
    logger.info("Pipeline result: %s", result)
    logger.info("Final state: %s", result.state.value)
    logger.info("=" * 60)

    if result.state.value == "FAILED":
        sys.exit(1)


if __name__ == "__main__":
    main()
