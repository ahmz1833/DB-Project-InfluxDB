// Query 2: Identify functions deployed but inactive for at least 12 consecutive hours.
// Optimization: Requires raw data. The 'elapsed()' function is highly efficient for calculating time gaps.
// We first filter for actual invocations (count > 0) to ensure gaps are meaningful.

from(bucket: "${bucket}")
  |> range(start: ${start}, stop: ${stop})
  // Filter for the specific measurement and field, and only consider records with count > 0.
  |> filter(fn: (r) => r._measurement == "invocations" and r._field == "count" and r._value > 0)
  // Group by function to analyze each function's invocation timeline.
  |> group(columns: ["HashFunction"])
  // Keep only relevant columns for the elapsed calculation.
  |> keep(columns: ["HashFunction", "_time"])
  // Sort by time to ensure elapsed calculation is accurate.
  |> sort(columns: ["_time"])
  // Calculate the elapsed time between consecutive invocations.
  |> elapsed(unit: 1m, columnName: "inactive_period_min")
  // Output only the HashFunctions with inactive periods greater than 720 minutes (12 hours).
  |> filter(fn: (r) => r.inactive_period_min > 720)
  // For each function, find the maximum inactive period to report the longest downtime.
  |> group(columns: ["HashFunction"])
  |> max(column: "inactive_period_min")
  |> keep(columns: ["HashFunction", "max_inactive_period_min"])
