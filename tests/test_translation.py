"""Tests for pipeline translation."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.runner.pipeline_options import Twister2PipelineOptions
from src.translation.pipeline_translator import Twister2BatchPipelineTranslator
from src.translation.execution_environment import (
    Twister2PipelineExecutionEnvironment,
    UnsupportedOperationError,
)

import pytest


def test_translate_empty_pipeline():
    options = Twister2PipelineOptions()
    translator = Twister2BatchPipelineTranslator(options)
    result = translator.translate({"transforms": []})
    assert result["tset_graph"]["nodes"] == []
    assert result["tset_graph"]["edges"] == []


def test_translate_read_transform():
    options = Twister2PipelineOptions()
    translator = Twister2BatchPipelineTranslator(options)
    pipeline = {
        "transforms": [
            {
                "name": "MyRead",
                "type": "Read",
                "source": {"class": "TextIO.Read"},
                "inputs": [],
            }
        ]
    }
    result = translator.translate(pipeline)
    assert len(result["tset_graph"]["nodes"]) == 1
    assert result["tset_graph"]["nodes"][0]["tset_type"] == "SourceTSet"


def test_translate_pardo_transform():
    options = Twister2PipelineOptions()
    translator = Twister2BatchPipelineTranslator(options)
    pipeline = {
        "transforms": [
            {
                "name": "MyParDo",
                "type": "ParDo",
                "fn": {"class": "MyDoFn"},
                "inputs": [],
                "outputs": ["main", "errors"],
                "side_inputs": ["lookup_table"],
            }
        ]
    }
    result = translator.translate(pipeline)
    nodes = result["tset_graph"]["nodes"]
    assert len(nodes) == 1
    assert nodes[0]["config"]["compute_func"] == "DoFnFunction"
    assert "lookup_table" in result["side_inputs"]


def test_translate_group_by_key():
    options = Twister2PipelineOptions()
    translator = Twister2BatchPipelineTranslator(options)
    pipeline = {
        "transforms": [
            {
                "name": "MyGBK",
                "type": "GroupByKey",
                "inputs": [],
                "windowing_strategy": "FixedWindows",
            }
        ]
    }
    result = translator.translate(pipeline)
    nodes = result["tset_graph"]["nodes"]
    assert len(nodes) == 1
    assert nodes[0]["tset_type"] == "KeyedGatherTSet"
    assert nodes[0]["config"]["reduce_func"] == "GroupByWindowFunction"


def test_translate_unsupported_transform_raises():
    options = Twister2PipelineOptions()
    translator = Twister2BatchPipelineTranslator(options)
    pipeline = {
        "transforms": [
            {"name": "Bad", "type": "UnknownTransform", "inputs": []}
        ]
    }
    with pytest.raises(ValueError, match="No translator registered"):
        translator.translate(pipeline)


def test_streaming_detection_raises():
    options = Twister2PipelineOptions()
    env = Twister2PipelineExecutionEnvironment(options)
    pipeline = {
        "transforms": [
            {"name": "Unbounded", "type": "Read", "bounded": "UNBOUNDED"}
        ]
    }
    with pytest.raises(UnsupportedOperationError, match="Streaming is not supported"):
        env.translate(pipeline)
