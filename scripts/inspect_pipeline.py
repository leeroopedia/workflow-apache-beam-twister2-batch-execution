#!/usr/bin/env python3
"""
Inspect a Beam pipeline's translation to Twister2 TSet DAG.

This script demonstrates the pipeline translation step in isolation,
showing how Beam transforms are mapped to Twister2 TSet operations
without actually submitting a job.

Usage:
    python scripts/inspect_pipeline.py
    python scripts/inspect_pipeline.py --verbose
    python scripts/inspect_pipeline.py --help
"""

import argparse
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.runner.pipeline_options import Twister2PipelineOptions
from src.translation.execution_environment import Twister2PipelineExecutionEnvironment

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def build_example_pipeline() -> dict:
    """Build an example pipeline with various transform types."""
    return {
        "transforms": [
            {
                "name": "ReadInput",
                "type": "Read",
                "source": {"class": "TextIO.Read"},
                "inputs": [],
                "bounded": "BOUNDED",
            },
            {
                "name": "ExtractWords",
                "type": "ParDo",
                "fn": {"class": "ExtractWordsFn"},
                "inputs": ["read_ReadInput"],
                "outputs": ["main"],
                "side_inputs": [],
                "bounded": "BOUNDED",
            },
            {
                "name": "PairWithOnes",
                "type": "ParDo",
                "fn": {"class": "PairWithOnesFn"},
                "inputs": ["pardo_ExtractWords"],
                "outputs": ["main"],
                "side_inputs": [],
                "bounded": "BOUNDED",
            },
            {
                "name": "GroupWords",
                "type": "GroupByKey",
                "inputs": ["pardo_PairWithOnes"],
                "windowing_strategy": "GlobalWindows",
                "bounded": "BOUNDED",
            },
            {
                "name": "SumCounts",
                "type": "ParDo",
                "fn": {"class": "SumCountsFn"},
                "inputs": ["gbk_GroupWords"],
                "outputs": ["main"],
                "side_inputs": [],
                "bounded": "BOUNDED",
            },
        ],
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--verbose", action="store_true", help="Enable debug logging"
    )
    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    options = Twister2PipelineOptions()
    pipeline = build_example_pipeline()

    logger.info("Inspecting pipeline translation to Twister2 TSet DAG.")
    logger.info("Input pipeline has %d transforms.", len(pipeline["transforms"]))

    env = Twister2PipelineExecutionEnvironment(options)
    result = env.translate(pipeline)

    # Print the translated TSet graph
    tset_graph = result["tset_graph"]
    print("\n--- Translated TSet Graph ---\n")

    print("Nodes:")
    for node in tset_graph["nodes"]:
        print(f"  [{node['tset_type']}] {node['id']} (type={node['type']})")
        for key, value in node.get("config", {}).items():
            print(f"      {key}: {value}")

    print("\nEdges:")
    for edge in tset_graph["edges"]:
        print(f"  {edge['source']} -> {edge['target']}")

    print(f"\nSide Inputs: {result['side_inputs'] or '(none)'}")
    print(f"Leaves: {result['leaves']}")

    print("\n--- JSON Representation ---\n")
    # Convert sets to lists for JSON serialization
    json_result = {
        "tset_graph": tset_graph,
        "side_inputs": result["side_inputs"],
        "leaves": list(result["leaves"]),
    }
    print(json.dumps(json_result, indent=2))


if __name__ == "__main__":
    main()
