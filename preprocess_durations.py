#!/usr/bin/env python3
"""
Azure Functions Duration CSV to InfluxDB Line Protocol Preprocessor
Converts duration/memory CSV data to time-series InfluxDB format with progress tracking.
"""

import pandas as pd
import sys
import argparse
import re
import time
import numpy as np
from pathlib import Path
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

DATE_REGEX = re.compile(r"(\d{4}-\d{2}-\d{2})")
HASH_REGEX = re.compile(r"^[a-f0-9]{64}$")

def validate_hash(hash_value):
    """Validate hash format (64-character hexadecimal)."""
    return isinstance(hash_value, str) and HASH_REGEX.match(hash_value)

def validate_duration_row(row):
    """Validate a duration data row for anomalies and corruption."""
    try:
        # Extract values
        hash_owner = getattr(row, 'HashOwner', None)
        hash_app = getattr(row, 'HashApp', None) 
        hash_function = getattr(row, 'HashFunction', None)
        average = getattr(row, 'Average', None)
        count = getattr(row, 'Count', None)
        minimum = getattr(row, 'Minimum', None)
        maximum = getattr(row, 'Maximum', None)
        
        # 1. Validate hash fields
        if not validate_hash(hash_owner) or not validate_hash(hash_app) or not validate_hash(hash_function):
            return False, "Invalid hash format"
            
        # 2. Validate required numeric fields exist and are not null
        if pd.isna(count) or pd.isna(average):
            return False, "Missing required fields"
            
        # 3. Validate count is positive integer
        if not isinstance(count, (int, float)) or count < 0:
            return False, "Invalid count value"
            
        # 4. Validate durations are non-negative
        if not pd.isna(average) and average < 0:
            return False, "Negative average duration"
        if not pd.isna(minimum) and minimum < 0:
            return False, "Negative minimum duration"
        if not pd.isna(maximum) and maximum < 0:
            return False, "Negative maximum duration"
            
        # 5. Validate maximum duration threshold (24 hours = 86,400,000ms)
        MAX_DURATION_MS = 86_400_000
        if not pd.isna(maximum) and maximum > MAX_DURATION_MS:
            return False, f"Extreme maximum duration: {maximum}ms"
        if not pd.isna(average) and average > MAX_DURATION_MS:
            return False, f"Extreme average duration: {average}ms"
            
        # 6. Validate min <= average <= max relationship
        if not pd.isna(minimum) and not pd.isna(maximum) and minimum > maximum:
            return False, "Minimum > Maximum"
        if not pd.isna(minimum) and not pd.isna(average) and minimum > average:
            return False, "Minimum > Average"
        if not pd.isna(average) and not pd.isna(maximum) and average > maximum:
            return False, "Average > Maximum"
            
        # 7. Validate percentiles if they exist
        percentile_cols = [col for col in row._fields if 'percentile' in col]
        percentile_values = []
        for col in percentile_cols:
            val = getattr(row, col, None)
            if not pd.isna(val):
                if val < 0:
                    return False, f"Negative percentile: {col}={val}"
                if val > MAX_DURATION_MS:
                    return False, f"Extreme percentile: {col}={val}"
                percentile_values.append(val)
        
        # Check percentiles are in ascending order (basic check)
        if len(percentile_values) > 1:
            sorted_percentiles = sorted(percentile_values)
            if percentile_values != sorted_percentiles:
                # Allow some tolerance for minor ordering issues
                tolerance = 0.1  # 10% tolerance
                for i in range(len(percentile_values) - 1):
                    if percentile_values[i] > percentile_values[i + 1] * (1 + tolerance):
                        return False, "Percentiles not in ascending order"
        
        # 8. Validate count consistency
        if count == 0:
            # If count is 0, durations should be 0 or null
            if not pd.isna(average) and average > 0:
                return False, "Count=0 but average>0"
            if not pd.isna(maximum) and maximum > 0:
                return False, "Count=0 but maximum>0"
                
        return True, "Valid"
        
    except Exception as e:
        return False, f"Validation error: {str(e)}"

def parse_date_from_filename(filepath: Path) -> str:
    """Extract date from filename, exit if not found."""
    match = DATE_REGEX.search(filepath.name)
    if not match:
        print(f"Error: Could not find date in format YYYY-MM-DD in filename: {filepath.name}", file=sys.stderr)
        sys.exit(1)
    return match.group(1)

def estimate_total_rows(filepath: Path, sample_size: int = 1000) -> int:
    """Estimate total rows by sampling file."""
    try:
        file_size = filepath.stat().st_size
        with open(filepath, 'r') as f:
            sample_lengths = [len(line.encode('utf-8')) for i, line in enumerate(f) if i < sample_size]
            if sample_lengths:
                avg_length = sum(sample_lengths) / len(sample_lengths)
                return max(1, int(file_size / avg_length) - 1)  # -1 for header
    except Exception:
        pass
    return 1

def process_duration_dataframe(df, date_str):
    """Process duration DataFrame for stdin mode."""
    timestamp_ns = int(pd.to_datetime(date_str).timestamp() * 1e9)
    tag_columns = ['HashOwner', 'HashApp', 'HashFunction']
    field_columns = [col for col in df.columns if col not in tag_columns]
    
    lines = []
    total_filtered_rows = 0
    anomaly_counts = {}
    
    for row in df.itertuples(index=False):
        # Validate row for anomalies
        is_valid, reason = validate_duration_row(row)
        
        if not is_valid:
            total_filtered_rows += 1
            anomaly_counts[reason] = anomaly_counts.get(reason, 0) + 1
            continue  # Skip this row
        
        tags = ",".join([f"{col}={getattr(row, col)}" for col in tag_columns])
        
        fields_list = []
        for col in field_columns:
            value = getattr(row, col)
            if pd.isna(value):
                continue  # Skip null values
            
            # Format for InfluxDB (integers with 'i' suffix)
            if isinstance(value, int) or (isinstance(value, float) and value.is_integer()):
                fields_list.append(f"{col}={int(value)}i")
            else:
                fields_list.append(f"{col}={value}")

        if fields_list:
            fields = ",".join(fields_list)
            lines.append(f"durations,{tags} {fields} {timestamp_ns}")
    
    # Report filtering statistics
    filtered_pct = (total_filtered_rows / len(df)) * 100 if len(df) > 0 else 0
    print(f"📊 Processed {len(df):,} rows → {len(lines):,} lines | 🚫 {filtered_pct:.1f}% filtered", file=sys.stderr)
    
    if anomaly_counts:
        print(f"🔍 Anomaly breakdown:", file=sys.stderr)
        for reason, count in sorted(anomaly_counts.items(), key=lambda x: x[1], reverse=True):
            pct = (count / len(df)) * 100
            print(f"   • {reason}: {count:,} rows ({pct:.2f}%)", file=sys.stderr)
    
    return lines

def process_summary_to_lp(filepath: Path, chunksize: int = 1000):
    """Process duration/memory CSV file with progress tracking and data validation."""
    date_str = parse_date_from_filename(filepath)
    timestamp_ns = int(pd.to_datetime(date_str).timestamp() * 1e9)
    tag_columns = ['HashOwner', 'HashApp', 'HashFunction']
    
    try:
        # Initialize logging and estimation
        print(f"📂 Processing {filepath.name}...", file=sys.stderr)
        start_time = time.time()
        file_size_mb = filepath.stat().st_size / (1024 * 1024)
        estimated_total_rows = estimate_total_rows(filepath)
        print(f"   File size: {file_size_mb:.1f} MB | Estimated rows: ~{estimated_total_rows:,}", file=sys.stderr)
        
        # Process in chunks for large files
        chunk_count = total_lines_processed = total_output_lines = last_logged_lines = 0
        total_filtered_rows = 0
        anomaly_counts = {}
        
        for chunk in pd.read_csv(filepath, chunksize=chunksize):
            chunk_count += 1
            total_lines_processed += len(chunk)
            
            # Identify field columns (all non-tag columns)
            field_columns = [col for col in chunk.columns if col not in tag_columns]
            chunk_output_lines = 0
            chunk_filtered_rows = 0
            
            for row in chunk.itertuples(index=False):
                # Validate row for anomalies
                is_valid, reason = validate_duration_row(row)
                
                if not is_valid:
                    chunk_filtered_rows += 1
                    anomaly_counts[reason] = anomaly_counts.get(reason, 0) + 1
                    continue  # Skip this row
                
                tags = ",".join([f"{col}={getattr(row, col)}" for col in tag_columns])
                
                fields_list = []
                for col in field_columns:
                    value = getattr(row, col)
                    if pd.isna(value):
                        continue  # Skip null values
                    
                    # Format for InfluxDB (integers with 'i' suffix)
                    if isinstance(value, int) or (isinstance(value, float) and value.is_integer()):
                        fields_list.append(f"{col}={int(value)}i")
                    else:
                        fields_list.append(f"{col}={value}")

                if fields_list:
                    fields = ",".join(fields_list)
                    yield f"durations,{tags} {fields} {timestamp_ns}"
                    chunk_output_lines += 1
                    total_output_lines += 1
            
            total_filtered_rows += chunk_filtered_rows
            
            # Progress logging every 500 rows
            if total_lines_processed - last_logged_lines >= 500:
                elapsed = time.time() - start_time
                rate = total_lines_processed / elapsed if elapsed > 0 else 0
                progress = min(100.0, (total_lines_processed / estimated_total_rows) * 100)
                filtered_pct = (total_filtered_rows / total_lines_processed) * 100 if total_lines_processed > 0 else 0
                print(f"   🔄 Progress: {progress:.1f}% | {total_lines_processed:,}/{estimated_total_rows:,} rows → {total_output_lines:,} lines | {rate:.0f} rows/s | 🚫 {filtered_pct:.1f}% filtered", file=sys.stderr)
                last_logged_lines = total_lines_processed
                
        # Final statistics
        elapsed = time.time() - start_time
        final_rate = total_lines_processed / elapsed if elapsed > 0 else 0
        filtered_pct = (total_filtered_rows / total_lines_processed) * 100 if total_lines_processed > 0 else 0
        
        print(f"✅ Completed {filepath.name} in {elapsed:.1f}s", file=sys.stderr)
        print(f"   📈 Stats: {total_lines_processed:,} rows → {total_output_lines:,} lines | {final_rate:.0f} rows/s | {chunk_count} chunks", file=sys.stderr)
        print(f"   🚫 Filtered: {total_filtered_rows:,} rows ({filtered_pct:.1f}%) for data quality issues", file=sys.stderr)
        
        # Report anomaly breakdown if any found
        if anomaly_counts:
            print(f"   🔍 Anomaly breakdown:", file=sys.stderr)
            for reason, count in sorted(anomaly_counts.items(), key=lambda x: x[1], reverse=True):
                pct = (count / total_lines_processed) * 100
                print(f"      • {reason}: {count:,} rows ({pct:.2f}%)", file=sys.stderr)
        
        print("", file=sys.stderr)
            
    except Exception as e:
        print(f"Error processing {filepath}: {e}", file=sys.stderr)


def process_multiple_files_serial(filepaths: list):
    """Process multiple files serially with batch statistics."""
    print(f"🔄 Starting serial processing: {len(filepaths)} files", file=sys.stderr)
    print("", file=sys.stderr)
    
    overall_start = time.time()
    total_output_lines = 0
    
    for i, filepath in enumerate(filepaths, 1):
        print(f"📁 File {i}/{len(filepaths)}: {filepath.name}", file=sys.stderr)
        file_lines = 0
        for line in process_summary_to_lp(filepath):
            yield line
            file_lines += 1
            total_output_lines += 1
        print(f"✅ File {i} complete: {file_lines:,} lines", file=sys.stderr)
        print("", file=sys.stderr)
    
    elapsed = time.time() - overall_start
    print(f"🎉 Serial processing complete! {total_output_lines:,} total lines in {elapsed:.1f}s ({total_output_lines/elapsed:.0f} lines/s)", file=sys.stderr)

class DirectoryMonitorHandler(FileSystemEventHandler):
    """Handle new CSV files in directory monitoring mode."""
    def on_created(self, event):
        if not event.is_directory and event.src_path.endswith('.csv'):
            filepath = Path(event.src_path)
            print(f"New duration file detected: {filepath.name}. Processing...", file=sys.stderr)
            for line in process_summary_to_lp(filepath):
                print(line, flush=True)

def monitor_directory(dir_path: Path):
    """Process existing files then monitor for new ones."""
    print(f"🔍 Scanning directory: {dir_path}", file=sys.stderr)
    csv_files = list(dir_path.glob('*.csv'))
    
    if not csv_files:
        print(f"⚠️  No CSV files found in {dir_path}", file=sys.stderr)
        return
    
    print(f"📋 Found {len(csv_files)} CSV files - processing serially", file=sys.stderr)
    for line in process_multiple_files_serial(csv_files):
        print(line, flush=True)
    
    # Start monitoring for new files
    print(f"👀 Monitoring {dir_path} for new files... (Press Ctrl+C to stop)", file=sys.stderr)
    event_handler = DirectoryMonitorHandler()
    observer = Observer()
    observer.schedule(event_handler, str(dir_path), recursive=False)
    observer.start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        observer.stop()
    observer.join()
    print("Monitoring stopped.", file=sys.stderr)

def main():
    parser = argparse.ArgumentParser(description="Preprocess Duration data into InfluxDB Line Protocol.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--file", type=Path, help="Path to a single input CSV file.")
    group.add_argument("--dir", type=Path, help="Path to a directory to monitor for new CSV files.")
    group.add_argument("--batch", type=Path, help="Process all CSV files in a directory (batch mode, no monitoring).")
    group.add_argument("--stdin", action="store_true", help="Read from standard input.")
    parser.add_argument("--date", type=str, help="Date in YYYY-MM-DD format (required for --stdin mode).")
    args = parser.parse_args()

    print(f"🚀 Azure Functions Duration Preprocessor | Started: {time.strftime('%Y-%m-%d %H:%M:%S')}", file=sys.stderr)
    print("", file=sys.stderr)
    start_time = time.time()

    if args.file:
        print(f"📄 Single file mode: {args.file}", file=sys.stderr)
        for line in process_summary_to_lp(args.file):
            print(line)
        elapsed = time.time() - start_time
        print(f"🏁 Complete! Processing took {elapsed:.1f}s", file=sys.stderr)
        
    elif args.batch:
        print(f"📦 Batch mode: {args.batch}", file=sys.stderr)
        csv_files = list(args.batch.glob('*.csv'))
        if not csv_files:
            print(f"❌ No CSV files found", file=sys.stderr)
            return
        
        print(f"📊 Processing {len(csv_files)} files:", file=sys.stderr)
        for i, f in enumerate(csv_files, 1):
            print(f"   {i}. {f.name}", file=sys.stderr)
        print("", file=sys.stderr)
        
        for line in process_multiple_files_serial(csv_files):
            print(line)
        elapsed = time.time() - start_time
        print(f"🏁 Batch complete! Total time: {elapsed:.1f}s", file=sys.stderr)
        
    elif args.stdin:
        if not args.date:
            parser.error("--date is required when using --stdin")
        print(f"📥 Reading from stdin with date: {args.date}", file=sys.stderr)
        df = pd.read_csv(sys.stdin)
        lines = process_duration_dataframe(df, args.date)
        print(f"📤 Outputting {len(lines)} lines...", file=sys.stderr)
        for line in lines:
            print(line)
        elapsed = time.time() - start_time
        print(f"🏁 Stdin complete! {len(lines):,} lines in {elapsed:.1f}s", file=sys.stderr)
        
    elif args.dir:
        print(f"👀 Directory monitoring mode: {args.dir}", file=sys.stderr)
        monitor_directory(args.dir)

if __name__ == "__main__":
    main()
