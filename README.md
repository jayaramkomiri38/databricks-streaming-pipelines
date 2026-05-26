# Databricks Streaming & Declarative Pipelines

This repository contains streaming job implementations and declarative pipeline definitions for Databricks using PySpark and Databricks Delta Live Tables (DLT).

## Overview

Production-ready streaming applications and declarative pipelines for real-time data processing on Databricks. Includes Structured Streaming implementations, Delta Live Tables, and SCD Type 2 dimension management.

## Directory Structure

```
databricks-streaming-pipelines/
├── streaming/                     # Streaming job implementations
│   ├── __init__.py
│   ├── kafka_streaming.py         # Kafka source streaming
│   ├── file_streaming.py          # File source streaming
│   └── socket_streaming.py        # Socket source streaming
├── pipelines/                     # Declarative pipeline definitions
│   ├── __init__.py
│   ├── dlt_pipelines.py          # Delta Live Tables definitions
│   └── scd2_dimensions.py        # SCD Type 2 implementation
├── src/
│   ├── config/                   # Configuration management
│   │   ├── __init__.py
│   │   ├── config.py
│   │   ├── dev.yaml
│   │   ├── staging.yaml
│   │   └── prod.yaml
│   ├── transformations/          # Data transformation logic
│   │   ├── __init__.py
│   │   ├── stream_transformers.py
│   │   └── dimension_handlers.py
│   ├── utils/                    # Utility functions
│   │   ├── __init__.py
│   │   ├── spark_utils.py
│   │   └── checkpoint_utils.py
│   └── logging/                  # Logging setup
│       ├── __init__.py
│       └── logger.py
├── tests/                        # Unit and integration tests
│   ├── __init__.py
│   ├── test_streaming.py
│   └── test_pipelines.py
├── notebooks/                    # Databricks notebooks
│   ├── streaming_demo.py
│   └── dlt_demo.py
├── requirements.txt              # Python dependencies
├── setup.py                      # Package setup
├── .gitignore
└── README.md                     # This file
```

## Features

- **Structured Streaming**: Real-time data processing with Kafka, files, and sockets
- **Delta Live Tables**: Declarative pipelines with automatic data quality monitoring
- **SCD Type 2**: Dimension table management with historical tracking
- **Checkpointing**: Fault-tolerant streaming with checkpoint management
- **Configuration Management**: Environment-based configuration handling
- **Comprehensive Testing**: Unit tests for streaming and pipeline logic

## Installation

```bash
pip install -r requirements.txt
```

## Usage

### Running a Streaming Job

```bash
python -m streaming.kafka_streaming --env prod
```

### Running Delta Live Tables Pipeline

Create a Databricks job with:
```
Path: pipelines/dlt_pipelines.py
```

Or use Databricks CLI:
```bash
databricks pipelines create --config pipeline_config.json
```

## Configuration

Configuration files are in `src/config/`:
- `dev.yaml` - Development environment
- `staging.yaml` - Staging environment
- `prod.yaml` - Production environment

## Streaming Sources

### Kafka
```python
from streaming.kafka_streaming import run_kafka_streaming
run_kafka_streaming(brokers="localhost:9092", topic="my_topic")
```

### File
```python
from streaming.file_streaming import run_file_streaming
run_file_streaming(input_path="/path/to/files")
```

## SCD Type 2 Dimensions

Implements slowly changing dimensions with:
- Effective date tracking
- End date for historical records
- Current flag indicator
- Full audit trail

## Contributing

1. Create a feature branch
2. Add tests for new functionality
3. Ensure all tests pass: `pytest`
4. Submit a pull request

## License

MIT