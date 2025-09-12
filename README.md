# Azure Functions Dataset Analysis Project

A comprehensive database project analyzing Azure Functions telemetry data from Microsoft's public dataset using InfluxDB time-series database.

**Google Drive Folder (which have demonstration video and document) : [Link](https://drive.google.com/drive/folders/12bBjl58RTGtGTVbP_SanL3iVhmDEKhLh?usp=sharing)**

## Overview

This project analyzes Azure Functions (2019) telemetry data to gain insights into serverless computing workload patterns, performance characteristics, and resource utilization. The analysis covers function invocations, execution durations, and memory consumption patterns using **InfluxDB**, a powerful time-series database optimized for temporal data analysis.

### Team Members

- [AmirHossein MohammadZadeh](https://github.com/ahmz1833) (402106434)
- Nima Ghadirnia (402111323)
- Parsa Jafarnejadi (402111367)
- Alireza Kaviani (401110512)

### Instructor

- Dr. Maryam Ramezani

### Semester

- Second Semester 1403 (2025)

## Dataset

The project uses the Azure Functions Dataset 2019, which contains three main data categories:

- **Function Invocations**: Frequency and timing of function calls across different applications
- **Function Durations**: Execution time percentiles and performance metrics
- **App Memory**: Memory usage patterns and resource consumption statistics

**Source**: [Azure Public Dataset](https://azurepublicdatasettraces.blob.core.windows.net/azurepublicdatasetv2/azurefunctions_dataset2019/azurefunctions-dataset2019.tar.xz)

![Sample App Memory Usage](images/sample_app_memusage.png)
*Example visualization of application memory usage patterns over time*

## Project Architecture

The project follows a data pipeline architecture:

1. **Data Acquisition**: Automated download and extraction of the Azure Functions dataset
2. **Data Preprocessing**: CSV data transformation to InfluxDB Line Protocol format
3. **Data Ingestion**: High-performance streaming data import to InfluxDB
4. **Query Analysis**: Execution of 10 analytical queries to extract insights
5. **Performance Testing**: Multi-client concurrent query execution testing

## Project Structure

```text
├── preload_dataset.sh          # Dataset download and extraction script
├── preprocess_*.py             # Data preprocessing modules
│   ├── preprocess_invocations.py
│   ├── preprocess_durations.py
│   └── preprocess_memory.py
├── influx_writer.py            # InfluxDB data ingestion engine
├── query_runner.py             # Query execution framework
├── multiclient_test.py         # Concurrent performance testing
├── queries/                    # Flux query collection (10 queries)
├── results/                    # Query execution results
├── images/                     # Screenshots and visualizations
├── dataset/                    # Processed dataset files
└── requirements.txt            # Python dependencies
```

## Installation & Setup

### Prerequisites

- Python 3.8+
- InfluxDB 2.0+
- 5GB+ available disk space for dataset

### Environment Setup

1. **Clone the repository**:

   ```bash
   git clone <repository-url>
   cd "DB Project"
   ```

2. **Install dependencies**:

   ```bash
   pip install -r requirements.txt
   ```

3. **Configure InfluxDB connection**:

   ```bash
   cp .env.example .env
   # Edit .env with your InfluxDB credentials
   ```

4. **Set up InfluxDB database**:
   - Start InfluxDB service
   - Create organization and bucket
   - Generate authentication token
   - Update `.env` file with credentials

## Usage Guide

### 1. Data Acquisition

Download and extract the Azure Functions dataset:

```bash
./preload_dataset.sh
```

This script:

- Downloads the 143MB XZ compressed dataset from Azure public storage
- Extracts and reorganizes files into appropriate directories (2.0GB on disk)

### 2. Data Preprocessing & Ingestion

The preprocessing scripts convert CSV data to InfluxDB Line Protocol format with real-time streaming capabilities:

#### Invocations Data

```bash
./preprocess_invocations.py --batch dataset/invocations | python3 influx_writer.py
```

#### Function Durations Data

```bash
./preprocess_durations.py --batch dataset/function_durations | python3 influx_writer.py
```

#### Memory Usage Data

```bash
./preprocess_memory.py --batch dataset/app_memory | python3 influx_writer.py
```

![Dataset Import Process](images/import_invocations.png)
*Data import process showing real-time progress tracking*

![Import Completion](images/import_invocations_done.png)
*Successful completion of dataset import with performance metrics*

#### Preprocessing Features

- **Stream Processing**: Supports file/stdin/directory input with stdout output
- **Data Validation**: Hash verification, anomaly detection, and data cleansing
- **Progress Tracking**: Real-time progress indicators and performance metrics
- **Error Handling**: Robust error recovery and logging
- **Unix Socket Support**: Can be configured for continuous data streaming (optional)

#### InfluxDB Writer Features

- **Line Protocol Parsing**: Reads InfluxDB Line Protocol from stdin
- **Batch Processing**: Configurable batch sizes for optimal performance
- **Connection Management**: Automatic retry and connection pooling
- **Memory Optimization**: Efficient memory usage for large datasets
- **Progress Monitoring**: Real-time ingestion statistics

### 3. Query Analysis

Execute analytical queries using the query runner framework:

```bash
./query_runner.py queries/01_peak_invocation.flux \
  -p start=2019-07-01T00:00:00Z \
  -p stop=2019-07-15T00:00:00Z \
  -p top_n=100 \
  -o results -v
```

#### Query Runner Features

- **Parameter Substitution**: Dynamic query parameterization
- **Output Formats**: CSV, JSON, and formatted table output
- **Performance Metrics**: Execution time measurement and memory usage
- **Verbose Logging**: Detailed execution information
- **Error Handling**: Comprehensive error reporting and debugging

### 4. Performance Testing

Test concurrent query execution performance:

```bash
python3 multiclient_test.py
```

This script executes multiple queries simultaneously to test database performance under load.

![Multi-client Performance Test](images/multitest_run.png)
*Concurrent query execution testing with 2 simultaneous clients*

![High Load Performance](images/high_load.png)
*System performance metrics under high concurrent load*

## Query Collection

The project includes 10 analytical queries designed to extract insights from the Azure Functions dataset:

| Query | Description | Purpose |
|-------|-------------|---------|
| 01 | Peak Invocation Analysis | Find functions with highest invocation counts |
| 02 | Inactive Functions Detection | Identify underutilized functions |
| 03 | Function Instability Analysis | Detect functions with variable usage patterns |
| 04 | Invocations vs Duration Correlation | Analyze relationship between calls and performance |
| 05 | Resource-Intensive Owners | Find applications consuming most resources |
| 06 | Invocation Anomaly Detection | Detect unusual invocation patterns |
| 07 | Application Downsizing Candidates | Identify over-provisioned applications |
| 08 | Function Importance Metrics | Calculate function criticality scores |
| 09 | Duration Fluctuation Analysis | Analyze performance consistency |
| 10 | Memory Usage Tracking | Monitor memory consumption patterns |


## Results & Visualizations

All query results are automatically saved to the `results/` directory in CSV format. The `images/` directory contains:

- **Data Import Progress**: Screenshots showing dataset ingestion process
- **Query Execution Results**: Visual representations of query outputs
- **Performance Metrics**: Concurrent testing results and performance charts
- **System Load**: Database performance under various load conditions

### Sample Query Results

![Query 01 Results](images/run_query_01.png)
*Peak invocation analysis showing top functions with highest call counts*

![Query 03 Results](images/run_query_03.png)
*Function instability analysis showing usage pattern variations*

![Query 07 Results](images/run_query_07.png)
*Application downsizing candidates identification*

![Query 10 Results](images/run_query_10.png)
*Memory usage tracking and analysis*

### Sample Results

- `import_invocations.png` & `import_invocations_done.png`: Dataset import process
- `run_query_01.png` to `run_query_10.png`: Individual query execution results
- `multitest_run.png`: Concurrent performance testing results
- `high_load.png`: System performance under high load

## Performance Metrics

### Data Ingestion Performance
- **Invocations Dataset**: ~2.5M records processed
- **Durations Dataset**: ~1.8M records processed  
- **Memory Dataset**: ~950K records processed
- **Total Processing Time**: Varies by system (typically 30-60 minutes)

### Query Performance
- **Single Query Execution**: 50ms - 5s depending on complexity
- **Concurrent Execution**: Tested with 2-10 simultaneous clients
- **Memory Usage**: Optimized for large dataset analysis

## Technical Implementation

### Data Pipeline Architecture
```
CSV Files → Preprocessing → Line Protocol → InfluxDB → Flux Queries → Results
```

### Key Components

1. **Preprocessing Scripts**: Convert CSV to time-series format with validation
2. **InfluxDB Writer**: High-performance data ingestion with batching
3. **Query Framework**: Parameterized query execution with metrics
4. **Testing Suite**: Concurrent performance evaluation

### Database Schema

**Bucket**: `azure_functions_project`

#### Measurement: `invocations`

- **Tags**:
  - `HashOwner`, `HashApp`, `HashFunction`, `Trigger`

- **Fields**:
  - `count` (integer)

- **Timestamp**: Nanosecond precision

#### Measurement: `durations`

- **Tags**:
  - `HashOwner`, `HashApp`, `HashFunction`

- **Fields**:
  - `Average` (float)
  - `Count` (integer)
  - `Minimum` (float)
  - `Maximum` (float)
  - `percentile_Average_0` (float)
  - `...` (additional percentiles)

- **Timestamp**: Nanosecond precision

#### Measurement: `memory`

- **Tags**:
  - `HashOwner`, `HashApp`

- **Fields**:
  - `SampleCount` (integer)
  - `AverageAllocatedMb` (float)
  - `AverageAllocatedMb_pct1` (float)
  - `...` (additional percentiles)

- **Timestamp**: Nanosecond precision


## Dependencies

Key Python packages (see `requirements.txt` for complete list):

- `influxdb-client==1.49.0`: InfluxDB client library
- `pandas==2.3.2`: Data manipulation and analysis
- `rich==14.1.0`: Enhanced terminal output and progress bars
- `watchdog==6.0.0`: File system monitoring for streaming
- `python-dotenv==1.1.1`: Environment configuration management

## Contributing

This is an academic project. For questions or issues, please contact the team members listed above.

## License

This project is created for educational purposes as part of a database course at the university.

---

**Note**: This project demonstrates practical application of time-series databases for large-scale data analysis in serverless computing environments.
