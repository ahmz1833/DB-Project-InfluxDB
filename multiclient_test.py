#!/usr/bin/env python3
import subprocess
import threading
import time

import subprocess
import time
from concurrent.futures import ThreadPoolExecutor

# --- 1. COMMAND LIBRARY ---
COMMANDS = {
    "q1_peak_invocations": [
		"./query_runner.py", "queries/01_peak_invocation.flux",
		"-p", "start=2019-07-01T00:00:00Z", "-p", "stop=2019-07-15T00:00:00Z", "-p", "top_n=100",
		"-o", "results", "-v"
    ],
    "q2_inactive_functions": [
        "./query_runner.py", "queries/02_inactive_functions.flux",
        "-p", "start=2019-07-01T00:00:00Z", "-p", "stop=2019-07-15T00:00:00Z",
        "-o", "results", "-v"
    ],
    "q3_unstable_usage": [
        "./query_runner.py", "queries/03_function_unstable_usage.flux",
        "-p", "start=2019-07-01T00:00:00Z", "-p", "stop=2019-07-15T00:00:00Z", "-p", "top_n=100",
        "-o", "results", "-v"
    ],
    "q4_invocations_vs_duration": [
		"./query_runner.py", "queries/04_invocations_vs_duration.flux",
        "-p", "start=2019-07-01T00:00:00Z", "-p", "stop=2019-07-15T00:00:00Z",
        "-o", "results", "-v"
    ],
    "q5_top_owners": [
		"./query_runner.py", "queries/05_most_res_intensive_owners.flux",
		"-p", "start=2019-07-01T00:00:00Z", "-p", "stop=2019-07-15T00:00:00Z",
		"-o", "results", "-v"
	],
    "q6_anomaly_detection": [
		"./query_runner.py", "queries/06_invocation_anomaly_detection.flux",
		"-p", "start=2019-07-01T00:00:00Z", "-p", "stop=2019-07-15T00:00:00Z",
		"-o", "results", "-v"
	],
    "q7_inefficient_apps": [
        "./query_runner.py", "queries/07_find_apps_to_downsize.flux",
        "-p", "start=2019-07-01T00:00:00Z", "-p", "stop=2019-07-15T00:00:00Z",
        "-o", "results", "-v"
    ],
    "q8_important_functions": [
		"./query_runner.py", "queries/08_function_importance_metric.flux",
		"-p", "start=2019-07-01T00:00:00Z", "-p", "stop=2019-07-15T00:00:00Z", "-p", "top_n=100",
		"-o", "results", "-v"
	],
    "q9_function_fluctuations": [
		"./query_runner.py", "queries/09_duration_fluctuations.flux",
		"-p", "start=2019-07-01T00:00:00Z", "-p", "stop=2019-07-15T00:00:00Z",
		"-o", "results", "-v"
	],
    "q10_app_memusage": [
		"./query_runner.py", "queries/10_track_app_memory.flux",
		"-p", "start=2019-07-01T00:00:00Z", "-p", "stop=2019-07-15T00:00:00Z",
        "-p", "app=11875dcd00b3bba5d2337ab0f33e78f1d5e7984c1872e461ffffc2d143fcdada",
		"-o", "results", "-v"
	]
}

# --- 2. COMMAND EXECUTOR ---
def execute_command(command_name, client_id, verbose=True):
    """Executes a command from the library using subprocess and prints the execution time."""
    if command_name not in COMMANDS:
        print(f"❌ Client {client_id}: Command '{command_name}' not found!")
        return

    command_args = COMMANDS[command_name]
    start_time = time.time()
    print(f"🔄 Client {client_id}: Starting {command_name}...")
    
    try:
        result = subprocess.run(command_args, capture_output=True, text=True, check=True)
        end_time = time.time()
        execution_time = end_time - start_time
        print(f"✅ Client {client_id}: {command_name} completed in {execution_time:.2f}s")
        
        # Print subprocess output in dimmed mode (gray text) if verbose
        if verbose:
            if result.stdout.strip():
                print(f"\033[2m   📤 Client {client_id} stdout:\033[0m")
                for line in result.stdout.strip().split('\n'):
                    print(f"\033[2m   {line}\033[0m")
            
            if result.stderr.strip():
                print(f"\033[2m   📥 Client {client_id} stderr:\033[0m")
                for line in result.stderr.strip().split('\n'):
                    print(f"\033[2m   {line}\033[0m")
        
        return execution_time
        
    except subprocess.CalledProcessError as e:
        end_time = time.time()
        execution_time = end_time - start_time
        print(f"❌ Client {client_id}: {command_name} failed after {execution_time:.2f}s")
        
        # Print error output in dimmed mode (always show errors)
        if e.stdout and e.stdout.strip():
            print(f"\033[2m   📤 Client {client_id} stdout:\033[0m")
            for line in e.stdout.strip().split('\n'):
                print(f"\033[2m   {line}\033[0m")
        
        if e.stderr and e.stderr.strip():
            print(f"\033[2m   ❌ Client {client_id} stderr:\033[0m")
            for line in e.stderr.strip().split('\n'):
                print(f"\033[2m   {line}\033[0m")
        
        return None
        
    except FileNotFoundError:
        print(f"❌ Client {client_id}: Command file not found for {command_name}")
        return None

# --- 3. TEST SCENARIOS ---
def run_multiclient_test(scenario=1, verbose=True):
    """Run the multiclient test with specified scenario
    
    Args:
        scenario (int): Test scenario number (1-5)
        verbose (bool): Whether to show subprocess output in dimmed mode
    """
    scenarios = {
        1: ("Light Load Test", "Test basic functionality with minimal concurrent load (4 clients)", [
            ("q1_peak_invocations", 2),
            ("q2_inactive_functions", 1),
            ("q10_app_memusage", 1),
        ]),
        2: ("Medium Load Test", "Test moderate concurrent load with mixed query types (10 clients)", [
            ("q1_peak_invocations", 2),
            ("q4_invocations_vs_duration", 2),
            ("q5_top_owners", 2),
            ("q8_important_functions", 2),
            ("q3_unstable_usage", 1),
            ("q10_app_memusage", 1),
        ]),
        3: ("Heavy Load Test", "Test system under high concurrent load (20 clients)", [
            ("q1_peak_invocations", 3),
            ("q2_inactive_functions", 2),
            ("q3_unstable_usage", 2),
            ("q4_invocations_vs_duration", 3),
            ("q5_top_owners", 2),
            ("q6_anomaly_detection", 2),
            ("q7_inefficient_apps", 2),
            ("q8_important_functions", 2),
            ("q9_function_fluctuations", 1),
            ("q10_app_memusage", 1),
        ]),
        4: ("Stress Test", "Push system to limits with maximum concurrent queries (30 clients)", [
            ("q1_peak_invocations", 4),
            ("q2_inactive_functions", 3),
            ("q3_unstable_usage", 3),
            ("q4_invocations_vs_duration", 4),
            ("q5_top_owners", 3),
            ("q6_anomaly_detection", 3),
            ("q7_inefficient_apps", 3),
            ("q8_important_functions", 3),
            ("q9_function_fluctuations", 2),
            ("q10_app_memusage", 2),
        ]),
        5: ("All Queries Balanced Test", "Run all queries with equal distribution for comprehensive testing (20 clients)", [
            ("q1_peak_invocations", 2),
            ("q2_inactive_functions", 2),
            ("q3_unstable_usage", 2),
            ("q4_invocations_vs_duration", 2),
            ("q5_top_owners", 2),
            ("q6_anomaly_detection", 2),
            ("q7_inefficient_apps", 2),
            ("q8_important_functions", 2),
            ("q9_function_fluctuations", 2),
            ("q10_app_memusage", 2),
        ])
    }
    
    if scenario not in scenarios:
        print(f"❌ Invalid scenario {scenario}. Available scenarios: 1-5")
        return
    
    scenario_name, scenario_desc, test_scenario = scenarios[scenario]
    total_clients = sum(c for _, c in test_scenario)
    
    print(f"🎯 Running {scenario_name}")
    print(f"📝 {scenario_desc}")
    print(f"👥 Total clients: {total_clients}")
    print("-" * 60)
    
    # --- Test Execution ---
    print(f"🚀 Starting test execution...")
    
    # Use ThreadPoolExecutor for better thread management
    with ThreadPoolExecutor(max_workers=50) as executor:
        futures = []
        client_id_counter = 1
        
        for command_name, num_clients in test_scenario:
            for _ in range(num_clients):
                future = executor.submit(execute_command, command_name, client_id_counter, verbose)
                futures.append((future, command_name, client_id_counter))
                client_id_counter += 1
        
        # Collect results
        total_start_time = time.time()
        successful_queries = 0
        failed_queries = 0
        total_execution_time = 0
        
        for future, command_name, client_id in futures:
            execution_time = future.result()
            if execution_time is not None:
                successful_queries += 1
                total_execution_time += execution_time
            else:
                failed_queries += 1
        
        total_test_time = time.time() - total_start_time
        
        # Print summary statistics
        print("\n" + "="*60)
        print("📊 TEST SUMMARY")
        print("="*60)
        print(f"Scenario: {scenario_name}")
        print(f"Total Test Duration: {total_test_time:.2f}s")
        print(f"Successful Queries: {successful_queries}")
        print(f"Failed Queries: {failed_queries}")
        if (successful_queries + failed_queries) > 0:
            print(f"Success Rate: {(successful_queries/(successful_queries+failed_queries)*100):.1f}%")
        if successful_queries > 0:
            print(f"Average Query Time: {(total_execution_time/successful_queries):.2f}s")
        print(f"Total Clients: {successful_queries + failed_queries}")
        print("="*60)
        print("🎉 Test completed!")

if __name__ == "__main__":
    import sys
    
    # Command line argument handling
    verbose_mode = True
    scenario_num = 1
    
    if len(sys.argv) > 1:
        for arg in sys.argv[1:]:
            if arg == "--quiet" or arg == "-q":
                verbose_mode = False
            elif arg == "--verbose" or arg == "-v":
                verbose_mode = True
            elif arg == "--help" or arg == "-h":
                print("Usage: python multiclient_test.py [scenario_number] [options]")
                print("Available scenarios:")
                print("  1 - Light Load Test (4 clients)")
                print("  2 - Medium Load Test (10 clients)")
                print("  3 - Heavy Load Test (20 clients)")
                print("  4 - Stress Test (30 clients)")
                print("  5 - All Queries Balanced Test (20 clients)")
                print("Options:")
                print("  -v, --verbose  Show subprocess output (default)")
                print("  -q, --quiet    Hide subprocess output")
                print("  -h, --help     Show this help message")
                exit(0)
            else:
                try:
                    scenario_num = int(arg)
                except ValueError:
                    print("❌ Please provide a valid scenario number (1-5)")
                    print("Usage: python multiclient_test.py [scenario_number] [options]")
                    exit(1)
        
        run_multiclient_test(scenario_num, verbose_mode)
    else:
        # Default to scenario 1 if no argument provided
        run_multiclient_test(1, verbose_mode)