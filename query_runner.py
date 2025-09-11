#!/usr/bin/env python3
"""
Flux Query Runner for InfluxDB
A simple, robust tool for executing Flux queries with parameter substitution.
"""

import time
import os
import sys
import argparse
import logging
import warnings
from pathlib import Path
from string import Template
from typing import Dict, List, Optional, Union
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor, as_completed

from dotenv import load_dotenv
from influxdb_client import InfluxDBClient
from influxdb_client.client.exceptions import InfluxDBError
from influxdb_client.client.warnings import MissingPivotFunction
import pandas as pd
from rich.console import Console
from rich.table import Table
from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn, TimeElapsedColumn
from rich.logging import RichHandler

# Suppress InfluxDB warnings for cleaner output
warnings.simplefilter("ignore", MissingPivotFunction)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    handlers=[RichHandler(show_time=False, show_path=False)]
)
logger = logging.getLogger(__name__)

# Load environment configuration
load_dotenv()

@dataclass
class QueryResult:
    """Container for query execution results."""
    filename: str
    success: bool
    execution_time_ms: float
    row_count: int
    data_size_mb: float = 0.0  # Add data size tracking
    error_message: Optional[str] = None
    dataframe: Optional[pd.DataFrame] = None

@dataclass 
class ThroughputMetrics:
    """Container for throughput performance metrics."""
    total_queries: int
    successful_queries: int
    failed_queries: int
    total_execution_time_ms: float
    total_rows_processed: int
    total_data_size_mb: float
    queries_per_second: float
    rows_per_second: float
    data_throughput_mb_per_second: float
    average_query_time_ms: float

class InfluxConfig:
    """InfluxDB configuration manager."""
    
    def __init__(self):
        self.url = os.getenv("INFLUX_URL", "http://localhost:8086")
        self.token = os.getenv("INFLUX_TOKEN")
        self.org = os.getenv("INFLUX_ORG")
        self.bucket = os.getenv("INFLUX_BUCKET", "db_project_azure")
        self.timeout = int(os.getenv("INFLUX_TIMEOUT_MS", "100000"))  # Default to 10 seconds

        self._validate()
    
    def _validate(self):
        """Validate required configuration."""
        missing = []
        if not self.token:
            missing.append("INFLUX_TOKEN")
        if not self.org:
            missing.append("INFLUX_ORG")
            
        if missing:
            logger.error(f"Missing required environment variables: {', '.join(missing)}")
            logger.error("Please check your .env file or environment variables.")
            sys.exit(1)


class FluxQueryRunner:
    """Main query runner class."""
    
    def __init__(self, config: InfluxConfig):
        self.config = config
        self.console = Console()
        
    def execute_query(self, query_file: Path, parameters: Dict[str, str]) -> QueryResult:
        """Execute a single Flux query with parameter substitution."""
        try:
            # Read and validate query file
            if not query_file.exists():
                return QueryResult(
                    filename=query_file.name,
                    success=False,
                    execution_time_ms=0.0,
                    row_count=0,
                    error_message=f"Query file not found: {query_file}"
                )
            
            with open(query_file, 'r', encoding='utf-8') as f:
                query_template = Template(f.read())
            
            # Substitute parameters
            try:
                flux_query = query_template.substitute(parameters)
            except KeyError as e:
                return QueryResult(
                    filename=query_file.name,
                    success=False,
                    execution_time_ms=0.0,
                    row_count=0,
                    error_message=f"Missing parameter: {e}"
                )
            
            # Debug: Log the substituted query
            logger.debug(f"Executing query:\n{flux_query}")
            
            # Execute query with increased timeout
            with InfluxDBClient(
                url=self.config.url,
                token=self.config.token,
                org=self.config.org,
                timeout=self.config.timeout
            ) as client:
                query_api = client.query_api()
                
                start_time = time.perf_counter()
                result = query_api.query_data_frame(query=flux_query)
                end_time = time.perf_counter()
                
                execution_time_ms = (end_time - start_time) * 1000
        
                # Handle different result types
                if isinstance(result, list):
                    if result:
                        dataframe = pd.concat(result, ignore_index=True)
                    else:
                        dataframe = pd.DataFrame()
                else:
                    dataframe = result if result is not None else pd.DataFrame()
                
                # Calculate data size (rough estimation)
                data_size_mb = 0.0
                if not dataframe.empty:
                    # Estimate memory usage in MB
                    data_size_mb = dataframe.memory_usage(deep=True).sum() / (1024 * 1024)
                
                return QueryResult(
                    filename=query_file.name,
                    success=True,
                    execution_time_ms=execution_time_ms,
                    row_count=len(dataframe),
                    data_size_mb=data_size_mb,
                    dataframe=dataframe
                )
                
        except InfluxDBError as e:
            return QueryResult(
                filename=query_file.name,
                success=False,
                execution_time_ms=0.0,
                row_count=0,
                data_size_mb=0.0,
                error_message=f"InfluxDB error: {str(e)}"
            )
        except Exception as e:
            return QueryResult(
                filename=query_file.name,
                success=False,
                execution_time_ms=0.0,
                row_count=0,
                data_size_mb=0.0,
                error_message=f"Unexpected error: {str(e)}"
            )
    
    def run_queries(
        self,
        query_files: List[Path],
        parameters: Dict[str, str],
        output_dir: Optional[Path] = None,
        verbose: bool = False,
        max_workers: int = 1
    ) -> List[QueryResult]:
        """Execute multiple queries and return results."""
        if not query_files:
            logger.warning("No query files to execute")
            return []
        
        results = []
        
        if max_workers == 1:
            # Sequential execution
            with Progress(
                SpinnerColumn(),
                TextColumn("[progress.description]{task.description}"),
                BarColumn(),
                TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
                TimeElapsedColumn(),
                console=self.console
            ) as progress:
                task = progress.add_task("Executing queries...", total=len(query_files))
                
                for query_file in query_files:
                    progress.update(task, description=f"Executing {query_file.name}...")
                    result = self.execute_query(query_file, parameters)
                    results.append(result)
                    
                    # Save to CSV if output directory specified
                    if output_dir and result.success and result.dataframe is not None:
                        output_dir.mkdir(parents=True, exist_ok=True)
                        csv_path = output_dir / f"{query_file.stem}.csv"
                        result.dataframe.to_csv(csv_path, index=False)
                        logger.info(f"Saved results to {csv_path}")
                    
                    progress.advance(task)
        else:
            # Parallel execution
            with Progress(
                SpinnerColumn(),
                TextColumn("[progress.description]{task.description}"),
                BarColumn(),
                TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
                TimeElapsedColumn(),
                console=self.console
            ) as progress:
                task = progress.add_task(f"Executing queries (workers: {max_workers})...", total=len(query_files))
                
                with ThreadPoolExecutor(max_workers=max_workers) as executor:
                    # Submit all queries
                    future_to_file = {
                        executor.submit(self.execute_query, qf, parameters): qf 
                        for qf in query_files
                    }
                    
                    # Collect results as they complete
                    for future in as_completed(future_to_file):
                        result = future.result()
                        results.append(result)
                        
                        # Save to CSV if output directory specified
                        if output_dir and result.success and result.dataframe is not None:
                            output_dir.mkdir(parents=True, exist_ok=True)
                            csv_path = output_dir / f"{result.filename.replace('.flux', '')}.csv"
                            result.dataframe.to_csv(csv_path, index=False)
                            logger.info(f"Saved results to {csv_path}")
                        
                        progress.advance(task)
        
        return results
    
    def calculate_throughput_metrics(self, results: List[QueryResult], total_wall_time_ms: float) -> ThroughputMetrics:
        """Calculate comprehensive throughput metrics."""
        successful_results = [r for r in results if r.success]
        
        total_queries = len(results)
        successful_queries = len(successful_results)
        failed_queries = total_queries - successful_queries
        
        total_execution_time_ms = sum(r.execution_time_ms for r in successful_results)
        total_rows_processed = sum(r.row_count for r in successful_results)
        total_data_size_mb = sum(r.data_size_mb for r in successful_results)
        
        # Calculate rates based on wall time (actual elapsed time)
        wall_time_seconds = total_wall_time_ms / 1000
        queries_per_second = successful_queries / wall_time_seconds if wall_time_seconds > 0 else 0
        rows_per_second = total_rows_processed / wall_time_seconds if wall_time_seconds > 0 else 0
        data_throughput_mb_per_second = total_data_size_mb / wall_time_seconds if wall_time_seconds > 0 else 0
        
        average_query_time_ms = total_execution_time_ms / successful_queries if successful_queries > 0 else 0
        
        return ThroughputMetrics(
            total_queries=total_queries,
            successful_queries=successful_queries,
            failed_queries=failed_queries,
            total_execution_time_ms=total_execution_time_ms,
            total_rows_processed=total_rows_processed,
            total_data_size_mb=total_data_size_mb,
            queries_per_second=queries_per_second,
            rows_per_second=rows_per_second,
            data_throughput_mb_per_second=data_throughput_mb_per_second,
            average_query_time_ms=average_query_time_ms
        )
    
    def display_results(self, results: List[QueryResult], throughput_metrics: ThroughputMetrics, verbose: bool = False):
        """Display query results in a formatted table with throughput metrics."""
        # Summary table
        table = Table(title="Query Execution Summary", title_style="bold cyan")
        table.add_column("Query File", style="magenta", no_wrap=True)
        table.add_column("Status", justify="center")
        table.add_column("Time (ms)", justify="right", style="green")
        table.add_column("Rows", justify="right", style="yellow")
        table.add_column("Data (MB)", justify="right", style="blue")
        
        for result in sorted(results, key=lambda x: x.filename):
            if result.success:
                status = "[bold green]✅ SUCCESS[/bold green]"
                time_str = f"{result.execution_time_ms:.2f}"
                rows_str = str(result.row_count)
                size_str = f"{result.data_size_mb:.3f}"
            else:
                status = "[bold red]❌ FAILED[/bold red]"
                time_str = "-"
                rows_str = "-"
                size_str = "-"
            
            table.add_row(result.filename, status, time_str, rows_str, size_str)
        
        self.console.print(table)
        
        # Throughput metrics table
        throughput_table = Table(title="Throughput Metrics", title_style="bold green")
        throughput_table.add_column("Metric", style="cyan")
        throughput_table.add_column("Value", style="white", justify="right")
        
        throughput_table.add_row("Total Queries", str(throughput_metrics.total_queries))
        throughput_table.add_row("Successful", str(throughput_metrics.successful_queries))
        throughput_table.add_row("Failed", str(throughput_metrics.failed_queries))
        throughput_table.add_row("", "")  # Separator
        throughput_table.add_row("Queries/Second", f"{throughput_metrics.queries_per_second:.2f}")
        throughput_table.add_row("Rows/Second", f"{throughput_metrics.rows_per_second:.0f}")
        throughput_table.add_row("Data Throughput (MB/s)", f"{throughput_metrics.data_throughput_mb_per_second:.3f}")
        throughput_table.add_row("", "")  # Separator
        throughput_table.add_row("Total Execution Time", f"{throughput_metrics.total_execution_time_ms:.2f} ms")
        throughput_table.add_row("Average Query Time", f"{throughput_metrics.average_query_time_ms:.2f} ms")
        throughput_table.add_row("Total Rows Processed", f"{throughput_metrics.total_rows_processed:,}")
        throughput_table.add_row("Total Data Processed", f"{throughput_metrics.total_data_size_mb:.3f} MB")
        
        self.console.print(throughput_table)
        
        # Show errors
        for result in results:
            if not result.success:
                self.console.print(f"\n[bold red]Error in {result.filename}:[/bold red]")
                self.console.print(f"  {result.error_message}")
        
        # Show detailed results if verbose
        if verbose:
            for result in results:
                if result.success and result.dataframe is not None and not result.dataframe.empty:
                    self._display_dataframe(result.filename, result.dataframe)
    
    def _display_dataframe(self, filename: str, df: pd.DataFrame):
        """Display a dataframe in a formatted table."""
        self.console.print(f"\n[bold magenta]Results for {filename}:[/bold magenta]")
        
        if df.empty:
            self.console.print("  [yellow]No data returned[/yellow]")
            return
        
        # Create table for the first 10 rows
        table = Table(show_header=True, header_style="bold blue")
        
        for col in df.columns:
            table.add_column(str(col))
        
        # Show first 10 rows
        display_rows = min(10, len(df))
        for _, row in df.head(display_rows).iterrows():
            table.add_row(*[str(item) for item in row])
        
        self.console.print(table)
        
        if len(df) > display_rows:
            self.console.print(f"  [dim]... and {len(df) - display_rows} more rows[/dim]")


def parse_parameters(param_list: List[str]) -> Dict[str, str]:
    """Parse command line parameters in KEY=VALUE format."""
    parameters = {}
    
    for param in param_list:
        if '=' not in param:
            raise ValueError(f"Invalid parameter format: {param}. Use KEY=VALUE format.")
        
        key, value = param.split('=', 1)
        parameters[key.strip()] = value.strip()
    
    return parameters


def get_query_files(path: Path, pattern: str) -> List[Path]:
    """Get list of query files based on path and pattern."""
    if path.is_file():
        if path.suffix == '.flux':
            return [path]
        else:
            logger.error(f"File {path} is not a .flux file")
            return []
    
    elif path.is_dir():
        query_files = sorted(list(path.glob(pattern)))
        flux_files = [f for f in query_files if f.suffix == '.flux']
        
        if not flux_files:
            logger.warning(f"No .flux files found in {path} matching pattern '{pattern}'")
        
        return flux_files
    
    else:
        logger.error(f"Path does not exist: {path}")
        return []

def main():
    """Main entry point for the query runner."""
    parser = argparse.ArgumentParser(
        description="Flux Query Runner for InfluxDB - Execute .flux queries with parameter substitution",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s --path queries/                                    # Run all .flux files in queries/
  %(prog)s --path queries/01_peak_invocation.flux            # Run single query
  %(prog)s --path queries/ --pattern "01_*.flux"             # Run queries matching pattern
  %(prog)s --path queries/ -p bucket=mydata -p start=-24h    # Run with parameters
  %(prog)s --path queries/ --output-dir results/ -v          # Save results and show details

Required Environment Variables:
  INFLUX_TOKEN    - InfluxDB authentication token
  INFLUX_ORG      - InfluxDB organization name
  
Optional Environment Variables:
  INFLUX_URL      - InfluxDB URL (default: http://localhost:8086)
  INFLUX_BUCKET   - Default bucket name (default: db_project_azure)
        """)
    
    parser.add_argument(
        "--path", 
        type=Path, 
        required=True,
        help="Path to .flux file or directory containing .flux files"
    )
    parser.add_argument(
        "--pattern", 
        type=str, 
        default="*.flux",
        help="File pattern to match (default: *.flux)"
    )
    parser.add_argument(
        "--output-dir", 
        type=Path,
        help="Directory to save query results as CSV files"
    )
    parser.add_argument(
        "-p", "--param",
        action="append",
        metavar="KEY=VALUE",
        default=[],
        help="Query parameters in KEY=VALUE format (can be used multiple times)"
    )
    parser.add_argument(
        "-v", "--verbose",
        action="store_true",
        help="Show detailed query results"
    )
    parser.add_argument(
        "--debug",
        action="store_true", 
        help="Enable debug logging (shows substituted queries)"
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=1,
        help="Number of parallel workers for query execution (default: 1, sequential)"
    )
    
    args = parser.parse_args()
    
    try:
        # Initialize configuration
        config = InfluxConfig()
        
        # Set debug logging if requested
        if args.debug:
            logging.getLogger().setLevel(logging.DEBUG)
        
        # Parse parameters
        parameters = parse_parameters(args.param)
        
        # Set default parameters if not provided
        if 'bucket' not in parameters:
            parameters['bucket'] = config.bucket
        if 'start' not in parameters:
            parameters['start'] = '-7d'  # Default to last 7 days
        if 'stop' not in parameters:
            parameters['stop'] = 'now()'
        
        # Get query files
        query_files = get_query_files(args.path, args.pattern)
        if not query_files:
            sys.exit(1)
        
        logger.info(f"Found {len(query_files)} query file(s)")
        
        # Execute queries with timing
        runner = FluxQueryRunner(config)
        start_time = time.perf_counter()
        
        results = runner.run_queries(
            query_files=query_files,
            parameters=parameters,
            output_dir=args.output_dir,
            verbose=args.verbose,
            max_workers=args.workers
        )
        
        end_time = time.perf_counter()
        wall_time_ms = (end_time - start_time) * 1000
        
        # Calculate throughput metrics
        throughput_metrics = runner.calculate_throughput_metrics(results, wall_time_ms)
        
        # Display results
        runner.display_results(results, throughput_metrics, verbose=args.verbose)
        
        # Exit with error code if any queries failed
        failed_count = sum(1 for r in results if not r.success)
        if failed_count > 0:
            sys.exit(1)
            
    except KeyboardInterrupt:
        logger.info("Operation cancelled by user")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
