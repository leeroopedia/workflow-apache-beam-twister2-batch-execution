"""Tests for Twister2PipelineOptions."""

import pytest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.runner.pipeline_options import Twister2PipelineOptions


def test_default_options():
    opts = Twister2PipelineOptions()
    assert opts.parallelism == 1
    assert opts.cluster_type == "standalone"
    assert opts.worker_cpus == 2
    assert opts.ram_megabytes == 2048
    assert opts.is_local_mode() is True


def test_local_mode_detection():
    opts = Twister2PipelineOptions(twister2_home=None)
    assert opts.is_local_mode() is True

    opts = Twister2PipelineOptions(twister2_home="")
    assert opts.is_local_mode() is True

    opts = Twister2PipelineOptions(twister2_home="/opt/twister2")
    assert opts.is_local_mode() is False


def test_validation_invalid_parallelism():
    opts = Twister2PipelineOptions(parallelism=0)
    with pytest.raises(ValueError, match="parallelism must be >= 1"):
        opts.validate()


def test_validation_invalid_cluster_type():
    opts = Twister2PipelineOptions(cluster_type="invalid")
    with pytest.raises(ValueError, match="Unsupported cluster_type"):
        opts.validate()


def test_validation_local_mode_forces_parallelism_1():
    opts = Twister2PipelineOptions(parallelism=4, twister2_home=None)
    opts.validate()
    assert opts.parallelism == 1


def test_validation_cluster_mode_keeps_parallelism():
    opts = Twister2PipelineOptions(
        parallelism=4, twister2_home="/opt/twister2"
    )
    opts.validate()
    assert opts.parallelism == 4
