#!/usr/bin/env python3
import os
import sys
import dotenv
from influxdb_client import InfluxDBClient, WriteOptions
import time
import queue
import threading
import signal
import gc
import psutil
import argparse
from datetime import datetime

dotenv.load_dotenv()

INFLUX_URL = os.getenv("INFLUX_URL", "http://localhost:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "YOUR_SUPER_SECRET_TOKEN")
INFLUX_ORG = os.getenv("INFLUX_ORG", "your-org")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "azure_functions_project")

# ANSI color codes
class Colors:
    RED = '\033[91m'
    GREEN = '\033[92m'
    YELLOW = '\033[93m'
    BLUE = '\033[94m'
    PURPLE = '\033[95m'
    CYAN = '\033[96m'
    BOLD = '\033[1m'
    RESET = '\033[0m'

class FastInfluxWriter:
    def __init__(self, batch_size=200000, max_workers=4):  # Reduced defaults for lower memory
        self.batch_size = min(batch_size, 200000) # Cap at 200k for memory efficiency
        self.max_workers = min(max_workers, 4)    # Limit workers to reduce memory overhead
        self.write_queue = queue.Queue(maxsize=self.max_workers * 2)
        self.total_lines = 0
        self.failed_lines = 0
        self.start_time = time.time()
        self.stats_lock = threading.Lock()
        self.shutdown_event = threading.Event()
        
        # Memory-optimized write options
        self.write_options = WriteOptions(
            batch_size=self.batch_size,
            flush_interval=500,
            jitter_interval=300,
            retry_interval=1000,
            max_retries=3,
            max_retry_delay=4000,
            exponential_base=2
        )
        
        # Set up signal handler for graceful shutdown
        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully"""
        self.log('WARNING', f'Received signal {signum}, initiating shutdown...')
        self.shutdown_event.set()
    
    def get_memory_usage(self):
        """Get current memory usage in MB"""
        try:
            process = psutil.Process(os.getpid())
            memory_info = process.memory_info()
            return memory_info.rss / 1024 / 1024  # Convert to MB
        except:
            return 0
    
    def force_gc_if_needed(self, threshold_mb=500):
        """Force garbage collection if memory usage exceeds threshold"""
        current_memory = self.get_memory_usage()
        if current_memory > threshold_mb:
            gc.collect()  # Force garbage collection
    
    def log(self, level, message, **kwargs):
        """Neat tabular logging with proper alignment and formatting"""
        # Memory optimization: pre-allocate color map as class variable
        if not hasattr(self.__class__, '_color_map'):
            self.__class__._color_map = {
                'INFO': Colors.CYAN,
                'SUCCESS': Colors.GREEN,
                'WARNING': Colors.YELLOW,
                'ERROR': Colors.RED,
                'STATS': Colors.PURPLE
            }
        
        timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
        color = self._color_map.get(level, Colors.CYAN)
        
        # Create tabular format with proper spacing
        time_col = f"{Colors.BLUE}{timestamp:<12}{Colors.RESET}"
        level_col = f"{color}{Colors.BOLD}[{level:>7}]{Colors.RESET}"
        
        # Handle different log types with consistent formatting
        if level == 'STATS':
            # Special formatting for statistics logs
            worker = f"W{kwargs.get('worker', '?')}" if 'worker' in kwargs else ""
            rate = f"{kwargs.get('rate', 0):>8,.1f}/s" if 'rate' in kwargs else ""
            total = f"{kwargs.get('total', 0):>9,}" if 'total' in kwargs else ""
            batch = f"{kwargs.get('batch', 0):>6,}" if 'batch' in kwargs else ""
            memory = f"{kwargs.get('memory', '0MB'):>7}" if 'memory' in kwargs else ""
            
            # Tabular stats format
            stats_line = (
                f"{time_col} {level_col} "
                f"{Colors.CYAN}{worker:<3}{Colors.RESET} │ "
                f"{Colors.GREEN}{rate:<12}{Colors.RESET} │ "
                f"{Colors.PURPLE}{total:<12} lines{Colors.RESET} │ "
                f"{Colors.YELLOW}{batch:<8} batch{Colors.RESET} │ "
                f"{Colors.RED}{memory:<8}{Colors.RESET} │ "
                f"{message}"
            )
            print(stats_line, file=sys.stderr, flush=True)
            
        elif level in ['INFO', 'SUCCESS', 'WARNING', 'ERROR']:
            # Standard log format with consistent alignment
            msg_col = f"{message:<40}"
            
            # Add additional info if present
            extra_info = []
            if 'batch' in kwargs:
                extra_info.append(f"{Colors.YELLOW}{kwargs['batch']:,} lines{Colors.RESET}")
            if 'worker' in kwargs:
                extra_info.append(f"{Colors.CYAN}W{kwargs['worker']}{Colors.RESET}")
            if 'retry' in kwargs:
                extra_info.append(f"{Colors.YELLOW}retry {kwargs['retry']}{Colors.RESET}")
            if 'time' in kwargs:
                extra_info.append(f"{Colors.BLUE}{kwargs['time']}{Colors.RESET}")
            if 'memory' in kwargs:
                extra_info.append(f"{Colors.RED}{kwargs['memory']}{Colors.RESET}")
            
            extra_str = f" │ {' │ '.join(extra_info)}" if extra_info else ""
            
            log_line = f"{time_col} {level_col} {msg_col}{extra_str}"
            print(log_line, file=sys.stderr, flush=True)
            
        else:
            print(f"{time_col} {level_col} {message}", file=sys.stderr, flush=True)
    
    def write_batch_with_retry(self, write_api, batch, worker_id, max_retries=3):
        """Write batch with exponential backoff retry"""
        for attempt in range(max_retries):
            if self.shutdown_event.is_set():
                self.log('INFO', f'Skipping write due to shutdown', worker=worker_id)
                return False
            
            try:
                write_api.write(bucket=INFLUX_BUCKET, record=batch, write_precision='ns')
                write_api.flush()
                return True
            except Exception as e:
                if attempt == max_retries - 1:
                    self.log('ERROR', f'Write failed after {max_retries} attempts: {str(e)[:80]}...', 
                            worker=worker_id, batch=len(batch))
                    return False
                
                wait_time = min(2 ** attempt, 5)  # Cap at 5 seconds
                if not self.shutdown_event.is_set():
                    self.log('WARNING', f'Write failed, retrying: {str(e)[:60]}...', 
                            worker=worker_id, retry=f'{attempt+1}/{max_retries}')
                    time.sleep(wait_time)
                else:
                    return False  # Don't retry during shutdown
        return False
    
    def worker_thread(self, client, worker_id):
        """Memory-optimized worker thread with better shutdown handling"""
        batch = None  # Pre-declare for memory management
        
        try:
            while not self.shutdown_event.is_set():
                try:
                    batch = self.write_queue.get(timeout=1)  # Short timeout for responsive shutdown
                    if batch is None:  # Stop signal
                        self.log('INFO', f'Worker {worker_id} received stop signal')
                        break
                    
                    write_api = client.write_api(write_options=self.write_options)
                    success = self.write_batch_with_retry(write_api, batch, worker_id)
                    write_api.close()
                    write_api.__del__()
                    del write_api  # Explicitly delete to free memory

                    # Update stats thread-safely
                    with self.stats_lock:
                        if success:
                            elapsed = time.time() - self.start_time
                            rate = self.total_lines / elapsed if elapsed > 0 else 0
                            memory_mb = self.get_memory_usage()
                            self.log('STATS', 'Batch written successfully', 
                                    worker=worker_id, batch=len(batch), total=self.total_lines, 
                                    rate=rate, memory=f'{memory_mb:.1f}MB')
                        else:
                            self.failed_lines += len(batch)
                            self.log('ERROR', 'Batch write failed permanently', 
                                    worker=worker_id, batch=len(batch))
                    
                    self.write_queue.task_done()
                    batch = None
                    
                    if self.total_lines % (self.batch_size * 2) == 0:
                        self.force_gc_if_needed()
                
                except queue.Empty:
                    continue
                except Exception as e:
                    if not self.shutdown_event.is_set():
                        self.log('ERROR', f'Worker error: {str(e)[:80]}...', worker=worker_id)
                    try:
                        self.write_queue.task_done()
                    except:
                        pass
                    finally:
                        if batch:
                            batch.clear()
                            batch = None
                    
        finally:
            if batch:
                batch.clear()
                del batch
            self.log('INFO', f'Worker {worker_id} stopped gracefully')
    
    def run(self):
        """Memory-optimized main execution method"""
        self.log('INFO', f'Starting memory-optimized writer', 
                batch=self.batch_size, worker=f'{self.max_workers} workers')
        
        with InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG) as client:
            workers = []
            for i in range(self.max_workers):
                worker = threading.Thread(target=self.worker_thread, args=(client, i+1))
                worker.daemon = True
                worker.start()
                workers.append(worker)
            
            self.log('INFO', f'Started {len(workers)} worker threads')
            
            batch = []
            lines_processed = 0
            
            try:
                for line in sys.stdin:
                    if self.shutdown_event.is_set():
                        break
                    
                    line = line.strip()
                    if line:
                        batch.append(line)
                        self.total_lines += 1
                        lines_processed += 1
                        
                        if len(batch) >= self.batch_size:
                            try:
                                self.write_queue.put(batch, timeout=5)
                                batch = []  # Create new list instead of clearing
                            except queue.Full:
                                if not self.shutdown_event.is_set():
                                    self.log('WARNING', 'Write queue full, reducing batch size temporarily')
                                    # Emergency smaller batch to reduce memory pressure
                                    if len(batch) > 1000:
                                        half_batch = batch[:len(batch)//2]
                                        self.write_queue.put(half_batch, timeout=1)
                                        batch = batch[len(batch)//2:]
                                    time.sleep(0.5)
                        
                        if lines_processed % (self.batch_size * self.write_queue.maxsize) == 0:
                            self.write_queue.join()
                            self.force_gc_if_needed(500)

                # Handle remaining data
                if batch and not self.shutdown_event.is_set():
                    self.write_queue.put(batch)
                    self.log('INFO', f'Queued final batch', batch=len(batch))
                    batch = None  # Clear reference immediately
                
                # Wait for completion if not shutting down
                if not self.shutdown_event.is_set():
                    self.log('INFO', 'Waiting for all writes to complete...')
                    self.write_queue.join()
                
            except KeyboardInterrupt:
                self.log('WARNING', 'Interrupted by user')
                self.shutdown_event.set()
            except Exception as e:
                self.log('ERROR', f'Processing error: {str(e)}')
                self.shutdown_event.set()
                raise
            finally:
                # Memory cleanup
                if 'batch' in locals() and batch:
                    batch.clear()
                    del batch
                
                # Cleanup workers with better shutdown handling
                self.log('INFO', 'Initiating graceful shutdown...')
                
                # Send stop signals to all workers
                for i in range(self.max_workers):
                    try:
                        self.write_queue.put(None, timeout=1)  # Short timeout for stop signals
                    except queue.Full:
                        self.log('WARNING', f'Could not send stop signal to worker {i+1}')
                
                # Wait for workers to finish with shorter timeout
                for i, worker in enumerate(workers):
                    worker.join(timeout=5)  # Shorter timeout
                    if worker.is_alive():
                        self.log('WARNING', f'Worker {i+1} did not stop in time, forcing shutdown')
                    else:
                        self.log('INFO', f'Worker {i+1} stopped successfully')
                
                # Final stats
                elapsed = time.time() - self.start_time
                rate = self.total_lines / elapsed if elapsed > 0 else 0
                success_rate = ((self.total_lines - self.failed_lines) / self.total_lines * 100) if self.total_lines > 0 else 0
                
                self.log('SUCCESS', f'Processing complete', 
                        total=self.total_lines, rate=rate, 
                        time=f'{elapsed:.1f}s')
                
                if self.failed_lines > 0:
                    self.log('WARNING', f'Failed to write {self.failed_lines:,} lines ({100-success_rate:.1f}%)')
                else:
                    self.log('SUCCESS', 'All lines written successfully (100%)')

def main():
    """Memory-optimized ultra-fast InfluxDB writer"""
    parser = argparse.ArgumentParser(description='Memory-optimized ultra-fast InfluxDB writer')
    parser.add_argument('--batch-size', '-b', type=int, 
                       default=200000,
                       help='Batch size for writing to InfluxDB (default: 200000, max: 200000)')
    parser.add_argument('--max-workers', '-w', type=int, 
                       default=4,
                       help='Maximum number of worker threads (default: 4, max: 4)')
    
    args = parser.parse_args()
    
    try:
        writer = FastInfluxWriter(batch_size=args.batch_size, max_workers=args.max_workers)
        initial_memory = writer.get_memory_usage()
        writer.log('INFO', f'Starting with initial memory usage: {initial_memory:.1f}MB')
        writer.run()
    except Exception as e:
        print(f"{Colors.RED}[FATAL]{Colors.RESET} {e}", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()
