#!/usr/bin/env python3
"""
Azure Functions CSV to InfluxDB Line Protocol Preprocessor
Converts wide-format CSV data to time-series InfluxDB format with progress tracking.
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

def validate_invocation_row(row):
    """Validate an invocation data row for anomalies and corruption."""
    try:
        # Extract required fields
        hash_owner = getattr(row, 'HashOwner', None)
        hash_app = getattr(row, 'HashApp', None)
        hash_function = getattr(row, 'HashFunction', None)
        trigger = getattr(row, 'Trigger', None)
        
        # 1. Validate hash fields
        if not validate_hash(hash_owner) or not validate_hash(hash_app) or not validate_hash(hash_function):
            return False, "Invalid hash format"
        
        # 2. Validate trigger field
        valid_triggers = {'http', 'timer', 'queue', 'blob', 'orchestration', 'activity', 'event', 'storage', 'others'}
        if not isinstance(trigger, str) or trigger not in valid_triggers:
            return False, f"Invalid trigger: {trigger}"
        
        # 3. Validate minute columns (should have values 0-1440)
        minute_cols = [attr for attr in row._fields if attr.isdigit()]
        total_invocations = 0
        extreme_spikes = 0
        
        for col in minute_cols:
            minute_num = int(col)
            if minute_num < 1 or minute_num > 1440:
                return False, f"Invalid minute column: {col}"
            
            value = getattr(row, col, 0)
            if pd.isna(value):
                continue
                
            # Check for negative values
            if value < 0:
                return False, f"Negative invocation count in minute {col}: {value}"
                
            # Check for extreme spikes (> 10,000 invocations per minute seems unrealistic)
            if value > 10000:
                extreme_spikes += 1
                
            total_invocations += value
            
        # 4. Check for extreme total invocations (> 1M per day)
        if total_invocations > 1_000_000:
            return False, f"Extreme total invocations: {total_invocations}"
            
        # 5. Check for too many extreme spikes (> 10% of non-zero minutes)
        non_zero_minutes = sum(1 for col in minute_cols if getattr(row, col, 0) > 0)
        if non_zero_minutes > 0 and (extreme_spikes / non_zero_minutes) > 0.1:
            return False, f"Too many extreme spikes: {extreme_spikes}/{non_zero_minutes}"
            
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

def process_chunk_to_lp_fast(chunk: pd.DataFrame, date_str: str, anomaly_counts: dict):
    """Convert DataFrame chunk to InfluxDB Line Protocol format with validation."""
    id_vars = ['HashOwner', 'HashApp', 'HashFunction', 'Trigger']
    chunk.columns = chunk.columns.astype(str)
    
    # Validate rows first
    valid_indices = []
    for idx, row in enumerate(chunk.itertuples(index=False)):
        is_valid, reason = validate_invocation_row(row)
        if not is_valid:
            anomaly_counts[reason] = anomaly_counts.get(reason, 0) + 1
        else:
            valid_indices.append(idx)
    
    # Filter to valid rows only
    if not valid_indices:
        return []
    
    valid_chunk = chunk.iloc[valid_indices]
    
    # Filter minute columns (1-1440)
    minute_columns = [col for col in valid_chunk.columns if col.isdigit() and 1 <= int(col) <= 1440]
    if not minute_columns:
        return []

    # Melt to long format and filter non-zero values
    df_long = pd.melt(valid_chunk, id_vars=id_vars, value_vars=minute_columns, var_name='minute', value_name='count')
    df_long = df_long[df_long['count'] > 0]
    if df_long.empty:
        return []

    # Calculate timestamps
    base_timestamp_ns = int(pd.to_datetime(date_str).timestamp() * 1e9)
    timestamps = base_timestamp_ns + (df_long['minute'].astype(int) - 1) * 60_000_000_000

    # Generate line protocol strings
    return [f"invocations,HashOwner={row.HashOwner},HashApp={row.HashApp},HashFunction={row.HashFunction},Trigger={row.Trigger} count={row.count}i {ts}"
            for row, ts in zip(df_long.itertuples(index=False), timestamps)]

def process_file_stream(filepath: Path, chunksize: int = 2000):
    """Process a single CSV file in chunks with progress tracking and data validation."""
    date_str = parse_date_from_filename(filepath)
    try:
        # Initialize logging and estimation
        print(f"📂 Processing {filepath.name}...", file=sys.stderr)
        start_time = time.time()
        file_size_mb = filepath.stat().st_size / (1024 * 1024)
        estimated_total_rows = estimate_total_rows(filepath)
        print(f"   File size: {file_size_mb:.1f} MB | Estimated rows: ~{estimated_total_rows:,}", file=sys.stderr)
        
        # Setup CSV reader with optimized dtypes
        csv_iterator = pd.read_csv(filepath, chunksize=chunksize, 
                                 dtype={'HashOwner': 'category', 'HashApp': 'category', 
                                        'HashFunction': 'category', 'Trigger': 'category'},
                                 low_memory=False)
        
        # Process chunks with progress tracking
        chunk_count = total_lines_processed = total_output_lines = last_logged_lines = 0
        anomaly_counts = {}
        
        for chunk in csv_iterator:
            chunk_count += 1
            original_chunk_size = len(chunk)
            total_lines_processed += original_chunk_size
            
            lines = process_chunk_to_lp_fast(chunk, date_str, anomaly_counts)
            total_output_lines += len(lines)
            
            # Progress logging every 500 rows
            if total_lines_processed - last_logged_lines >= 500:
                elapsed = time.time() - start_time
                rate = total_lines_processed / elapsed if elapsed > 0 else 0
                progress = min(100.0, (total_lines_processed / estimated_total_rows) * 100)
                expansion = total_output_lines / total_lines_processed if total_lines_processed > 0 else 0
                total_filtered = sum(anomaly_counts.values())
                filtered_pct = (total_filtered / total_lines_processed) * 100 if total_lines_processed > 0 else 0
                print(f"   🔄 Progress: {progress:.1f}% | {total_lines_processed:,}/{estimated_total_rows:,} rows → {total_output_lines:,} lines ({expansion:.0f}x) | {rate:.0f} rows/s | 🚫 {filtered_pct:.1f}% filtered", file=sys.stderr)
                last_logged_lines = total_lines_processed
            
            yield from lines
            
        # Final statistics
        elapsed = time.time() - start_time
        final_rate = total_lines_processed / elapsed if elapsed > 0 else 0
        expansion = total_output_lines / total_lines_processed if total_lines_processed > 0 else 0
        total_filtered = sum(anomaly_counts.values())
        filtered_pct = (total_filtered / total_lines_processed) * 100 if total_lines_processed > 0 else 0
        
        print(f"✅ Completed {filepath.name} in {elapsed:.1f}s", file=sys.stderr)
        print(f"   📈 Stats: {total_lines_processed:,} rows → {total_output_lines:,} lines ({expansion:.0f}x) | {final_rate:.0f} rows/s | {chunk_count} chunks", file=sys.stderr)
        print(f"   🚫 Filtered: {total_filtered:,} rows ({filtered_pct:.1f}%) for data quality issues", file=sys.stderr)
        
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
        for line in process_file_stream(filepath):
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
            print(f"New file detected: {filepath.name}. Processing...", file=sys.stderr)
            for line in process_file_stream(filepath):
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
    parser = argparse.ArgumentParser(description="Preprocess Azure Functions CSV data into InfluxDB Line Protocol.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--file", type=Path, help="Path to a single input CSV file.")
    group.add_argument("--dir", type=Path, help="Path to a directory to monitor for new CSV files.")
    group.add_argument("--stdin", action="store_true", help="Read from standard input.")
    group.add_argument("--batch", type=Path, help="Process all CSV files in a directory (batch mode, no monitoring).")
    parser.add_argument("--date", type=str, help="Date in YYYY-MM-DD format (required for --stdin mode).")
    args = parser.parse_args()

    print(f"🚀 Azure Functions Data Preprocessor | Started: {time.strftime('%Y-%m-%d %H:%M:%S')}", file=sys.stderr)
    print("", file=sys.stderr)
    start_time = time.time()

    if args.file:
        print(f"📄 Single file mode: {args.file}", file=sys.stderr)
        for line in process_file_stream(args.file):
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
        
    elif args.dir:
        print(f"👀 Directory monitoring mode: {args.dir}", file=sys.stderr)
        monitor_directory(args.dir)
        
    elif args.stdin:
        if not args.date:
            parser.error("--date is required when using --stdin")
        print(f"📥 Reading from stdin with date: {args.date}", file=sys.stderr)
        df = pd.read_csv(sys.stdin)
        lines = process_chunk_to_lp_fast(df, args.date)
        print(f"📤 Outputting {len(lines)} lines...", file=sys.stderr)
        for line in lines:
            print(line)
        elapsed = time.time() - start_time
        print(f"🏁 Stdin complete! {len(lines):,} lines in {elapsed:.1f}s", file=sys.stderr)

if __name__ == "__main__":
    main()
