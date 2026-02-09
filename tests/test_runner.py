"""Tests for the Twister2Runner."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.runner.pipeline_options import Twister2PipelineOptions
from src.runner.pipeline_result import PipelineState, Twister2PipelineResult
from src.runner.runner import Twister2Runner


def test_runner_creation():
    options = Twister2PipelineOptions(job_name="test-job")
    runner = Twister2Runner.from_options(options)
    assert runner.options.job_name == "test-job"


def test_runner_local_execution():
    options = Twister2PipelineOptions(job_name="local-test")
    runner = Twister2Runner(options)
    pipeline = {
        "transforms": [
            {
                "name": "ReadData",
                "type": "Read",
                "source": {"class": "TextIO.Read"},
                "inputs": [],
                "bounded": "BOUNDED",
            },
            {
                "name": "ProcessData",
                "type": "ParDo",
                "fn": {"class": "ProcessFn"},
                "inputs": ["read_ReadData"],
                "outputs": ["main"],
                "side_inputs": [],
                "bounded": "BOUNDED",
            },
        ],
    }
    result = runner.run(pipeline)
    assert result.state == PipelineState.DONE


def test_transform_override_application():
    options = Twister2PipelineOptions()
    runner = Twister2Runner(options)
    pipeline = {
        "transforms": [
            {"name": "Split", "type": "SplittableParDo", "inputs": []},
            {"name": "Normal", "type": "ParDo", "fn": {}, "inputs": [], "outputs": [], "side_inputs": []},
        ]
    }
    result = runner._apply_transform_overrides(pipeline)
    transforms = result["transforms"]
    assert transforms[0]["type"] == "ParDo"
    assert transforms[0]["override_applied"] == "SplittableParDo.OverrideFactory"
    assert "override_applied" not in transforms[1]


def test_pipeline_result_state_mapping():
    result = Twister2PipelineResult.from_twister2_state("COMPLETED")
    assert result.state == PipelineState.DONE

    result = Twister2PipelineResult.from_twister2_state("FAILED")
    assert result.state == PipelineState.FAILED

    result = Twister2PipelineResult.from_twister2_state("RUNNING")
    assert result.state == PipelineState.RUNNING

    result = Twister2PipelineResult.from_twister2_state("unknown")
    assert result.state == PipelineState.FAILED


def test_pipeline_result_wait_until_finish():
    result = Twister2PipelineResult(state=PipelineState.DONE)
    assert result.wait_until_finish() == PipelineState.DONE
