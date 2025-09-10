# Azure Functions Dataset Analysis Project

A database project for analyzing Azure Functions telemetry data from Microsoft's public dataset.

## Overview

This project analyzes the Azure Functions dataset (2019) which contains telemetry data including function invocations, execution durations, and memory usage patterns. The dataset provides insights into serverless computing workloads and performance characteristics.

## Dataset

The project uses the Azure Functions Dataset 2019, which includes:
- **Function Invocations**: Frequency and timing of function calls
- **Function Durations**: Execution time percentiles and performance metrics
- **App Memory**: Memory usage patterns and resource consumption

**Source**: [Azure Public Dataset](https://azurepublicdatasettraces.blob.core.windows.net/azurepublicdatasetv2/azurefunctions_dataset2019/azurefunctions-dataset2019.tar.xz)

## Project Structure

```
DB Project/
├── dataset/                    # Extracted and organized dataset files
│   ├── invocations/           # Function invocation data (CSV files)
│   ├── function_durations/    # Execution duration metrics (CSV files)
│   └── app_memory/           # Memory usage data (CSV files)
├── extract_azure_functions.sh # Script to download and extract dataset
├── preload_dataset.sh         # Dataset preprocessing script
├── .gitignore                 # Git ignore file
└── README.md                  # This file
```

## Getting Started

### Prerequisites

- Bash shell (Linux/macOS/WSL)
- `wget` or `curl` for downloading
- Basic command line tools (`tar`, `find`, etc.)

### Setup

1. **Clone or download this project**
2. **Extract the dataset** (automatic download if not present):
   ```bash
   chmod +x preload_dataset.sh
   ./preload_dataset.sh
   ```

### Dataset Structure

After extraction, the dataset will be organized as:
- `dataset/invocations/invocation_2019-07-XX.csv` - Daily invocation data
- `dataset/function_durations/function_durations_2019-07-XX.csv` - Performance metrics
- `dataset/app_memory/app_memory_2019-07-XX.csv` - Memory usage data

## Usage

[Add your specific analysis scripts and usage instructions here]

## Analysis Goals

[Describe your research questions and analysis objectives, such as:]
- Performance pattern analysis
- Resource utilization trends
- Scalability insights
- Cost optimization opportunities

## Tools and Technologies

- **Data Processing**: [Add your tools - Python/Pandas, R, SQL, etc.]
- **Database**: [Add your database choice - PostgreSQL, MySQL, etc.]
- **Visualization**: [Add your viz tools - Matplotlib, ggplot2, Tableau, etc.]
- **Analysis**: [Add your analysis frameworks]

## Results

[Add links to your analysis results, visualizations, and findings]

## Contributing

[Add contribution guidelines if this is a collaborative project]

## License

[Add appropriate license information]

## References

- [Azure Functions Dataset Documentation](https://github.com/Azure/AzurePublicDataset)
- [Related Research Papers]
- [Additional Resources]

## Contact

[Add your contact information]
