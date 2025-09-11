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
  // Filter for periods of inactivity greater than or equal to 720 minutes (12 hours).
  |> filter(fn: (r) => r.inactive_period_min > 720) // 12 hours = 720 minutes
