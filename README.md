# Apache Beam Twister2 Batch Execution

> Execute Apache Beam batch pipelines on the Twister2 HPC framework via TSet DAG translation and cluster submission.

## Overview

### What is this?

This repository demonstrates how the Apache Beam Twister2 Runner translates a standard Beam batch pipeline into Twister2's TSet (Typed Set) execution model. It covers the full lifecycle from pipeline configuration through transform translation, dependency packaging, job submission, and result collection. Twister2 is a high-performance computing (HPC) framework designed for efficient batch and data-parallel workloads.

### Why use this?

Running Beam pipelines on HPC infrastructure requires a runner that can translate Beam's abstract transform model into the target framework's execution primitives. The Twister2 Runner bridges this gap by converting Beam's ParDo, GroupByKey, Flatten, Read, and Window transforms into Twister2 TSet operations. This allows teams with existing Twister2 infrastructure to execute Beam pipelines without rewriting their data processing logic.

### When to use this?

Use this workflow when:
- You have batch data processing pipelines written with Apache Beam
- Your infrastructure runs Twister2 (standalone, Kubernetes, Mesos, Nomad, or Slurm)
- You need efficient inter-process communication for large-scale batch jobs
- You want to understand how a Beam runner translates pipelines to a target framework

**Example use cases:**
- Running word-count or ETL pipelines on a Twister2 HPC cluster
- Understanding the architecture of a Beam pipeline runner
- Evaluating Twister2 as a batch execution backend for Beam

**Note:** The Twister2 Runner is deprecated in Apache Beam and scheduled for removal in Beam 3.0.

---

## Quick Start

### Prerequisites

- Python 3.10+
- pip

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-beam-twister2-batch-execution.git
cd workflow-apache-beam-twister2-batch-execution
pip install -r requirements.txt
```

### Basic Usage

```bash
# Run the full pipeline workflow with default settings (local mode)
python scripts/run_pipeline.py

# Run with a specific configuration file
python scripts/run_pipeline.py --config config/pipeline_config.yaml

# Run with custom options
python scripts/run_pipeline.py --job-name my-batch-job --parallelism 4 --cluster-type kubernetes

# Inspect pipeline translation without executing
python scripts/inspect_pipeline.py

# Run tests
python -m pytest tests/ -v
```

---

## Project Structure

```
workflow-apache-beam-twister2-batch-execution/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline_config.yaml         # Default pipeline and cluster configuration
├── src/
│   ├── __init__.py
│   ├── runner/                       # Pipeline runner and result types
│   │   ├── __init__.py
│   │   ├── pipeline_options.py       # Twister2PipelineOptions configuration
│   │   ├── runner.py                 # Twister2Runner - main orchestrator
│   │   └── pipeline_result.py        # Twister2PipelineResult and state mapping
│   ├── translation/                  # Pipeline-to-TSet translation
│   │   ├── __init__.py
│   │   ├── execution_environment.py  # Translation orchestrator + streaming detection
│   │   ├── pipeline_translator.py    # Batch pipeline visitor-based translator
│   │   ├── batch/
│   │   │   ├── __init__.py
│   │   │   └── transform_translators.py  # Per-transform translators (ParDo, GBK, etc.)
│   │   ├── functions/
│   │   │   ├── __init__.py
│   │   │   ├── dofn_function.py      # DoFn lifecycle wrapper for TSet compute
│   │   │   ├── group_by_window_function.py  # Window-aware GBK reduce
│   │   │   └── batch_worker.py       # BeamBatchWorker - worker-side entry point
│   │   └── wrappers/
│   │       ├── __init__.py
│   │       └── bounded_source.py     # BoundedSource adapter for TSet sources
│   └── utils/
│       ├── __init__.py
│       ├── side_input_reader.py      # Side input access during DoFn execution
│       └── classpath_packager.py     # Dependency ZIP packaging for deployment
├── scripts/
│   ├── run_pipeline.py               # Main entry point - full workflow execution
│   └── inspect_pipeline.py           # Pipeline translation inspector
└── tests/
    ├── __init__.py
    ├── test_pipeline_options.py       # Configuration validation tests
    ├── test_translation.py            # Pipeline translation tests
    └── test_runner.py                 # Runner execution tests
```

**Why this structure?** The repository follows a data processing pipeline layout organized by responsibility. The `runner/` module handles orchestration and configuration (mirroring the Java `Twister2Runner`), `translation/` handles the Beam-to-TSet conversion (mirroring the Java translator hierarchy), and `utils/` provides supporting functionality. This separation matches how the original Apache Beam codebase organizes its runner implementations.

---

## Configuration

Pipeline configuration is managed through `config/pipeline_config.yaml` and CLI arguments.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `parallelism` | Number of parallel Twister2 workers | `1` |
| `cluster_type` | Target cluster: `standalone`, `nomad`, `kubernetes`, `mesos`, `slurm` | `standalone` |
| `twister2_home` | Path to Twister2 installation (empty = local mode) | `""` |
| `worker_cpus` | CPU cores allocated per worker | `2` |
| `ram_megabytes` | RAM in MB allocated per worker | `2048` |
| `job_name` | Name for the submitted Twister2 job | `beam-twister2-batch-job` |
| `job_type` | Packaging type: `java_zip` or `jar` | `java_zip` |
| `network_buffer_size` | Network buffer size for IPC | `32000` |

### Local vs. Cluster Mode

When `twister2_home` is unset or empty, the runner operates in **local mode** (single worker, in-process execution via `LocalSubmitter`). When set to a valid Twister2 installation path, the runner uses **cluster mode** (`Twister2Submitter`) to deploy to the configured cluster manager.

---

## Detailed Usage

### Workflow Steps

The Twister2 batch execution workflow follows six sequential steps:

**Step 1: Pipeline Configuration**
Configure `Twister2PipelineOptions` with cluster type, worker resources, and parallelism. The `Twister2RunnerRegistrar` enables auto-discovery via ServiceLoader.

**Step 2: Transform Override Application**
The runner applies `SplittableParDo.OverrideFactory` and `SplittableParDoNaiveBounded.OverrideFactory` to decompose splittable transforms into primitives the batch translator can handle.

**Step 3: Pipeline Translation**
`Twister2PipelineExecutionEnvironment` creates a `Twister2BatchPipelineTranslator` that visits each transform topologically and delegates to registered batch translators (ParDo, GroupByKey, Flatten, Read, Window, Impulse, CreateView).

**Step 4: Classpath Packaging**
All classpath JARs are scanned, Twister2's own JARs are filtered out, and the remaining dependencies are packaged into a ZIP archive for cluster distribution.

**Step 5: Job Submission**
The packaged job is submitted via `LocalSubmitter` (local mode) or `Twister2Submitter` (cluster mode). The `BeamBatchWorker` receives the serialized TSet DAG and executes it within the Twister2 runtime.

**Step 6: Execution and Result Collection**
TSet operations execute across workers. `DoFnFunction` manages the DoFn lifecycle, `GroupByWindowFunction` handles window-aware aggregation, and `Twister2PipelineResult` wraps the terminal state (DONE, FAILED, or CANCELLED).

### CLI Options

```bash
python scripts/run_pipeline.py --help

# Cluster mode example
python scripts/run_pipeline.py \
    --job-name etl-pipeline \
    --parallelism 8 \
    --cluster-type kubernetes \
    --twister2-home /opt/twister2 \
    --worker-cpus 4 \
    --ram-mb 4096

# Debug logging
python scripts/run_pipeline.py --verbose
```

---

## Development

### Running Tests

```bash
python -m pytest tests/ -v
```

### Code Style

The codebase uses type hints throughout and follows standard Python conventions. Docstrings reference the corresponding Java source locations for cross-referencing with the Apache Beam codebase.

---

## References

- [Apache Beam Repository](https://github.com/apache/beam) — Source implementation of the Twister2 Runner
- [Twister2 Documentation](https://twister2.org/docs/) — Twister2 HPC framework documentation
- [Beam Runners Overview](https://beam.apache.org/documentation/runners/) — Guide to available Beam runners
- [Twister2 Runner Source](https://github.com/apache/beam/tree/master/runners/twister2) — Java implementation this workflow is based on

---

## License

This project is provided for educational purposes. The original Apache Beam source code is licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
