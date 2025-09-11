// Query 10: Analyze the memory usage trend for a single application over 12 days.

from(bucket: "${bucket}")
    |> range(start: ${start}, stop: ${stop})
    |> filter(fn: (r) => r._measurement == "memory" and r._field == "AverageAllocatedMb")
    // Filter for the one specific application you chose.
    |> filter(fn: (r) => r.HashApp == "${app}")
    // Keep only the necessary columns for clarity.
    |> keep(columns: ["_time", "_value"])
    |> sort(columns: ["_time"])
