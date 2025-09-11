// Query 1: Peak Invocation Analysis
// Query to find the top N functions with the highest single-minute invocation count.

from(bucket: "${bucket}")
  |> range(start: ${start}, stop: ${stop})
  // Filter for the specific measurement and field.
  |> filter(fn: (r) => r._measurement == "invocations" and r._field == "count")
  // Group the data by each unique function. Each function's data is now a separate table.
  |> group(columns: ["HashFunction"])
  // Find the single record with the maximum value (the peak) within each group.
  |> max(column: "_value")
  // Ungroup all results into a single table to allow for a global sort.
  |> group()
  // Sort the results by the peak value in descending order.
  |> rename(columns: {_time: "peak_time", _value: "peak_count"})
  // Keep only the necessary columns for the final report.
  |> keep(columns: ["HashFunction", "peak_time", "peak_count"])
  // Limit the output to the top N functions as specified by the user.
  |> top(n: ${top_n}, columns: ["peak_count"])
