// Query 8: Create an importance score for each function.

// 1. Calculate total invocations for each function.
total_invocations_by_func = from(bucket: "${bucket}")
    |> range(start: ${start}, stop: ${stop})
    |> filter(fn: (r) => r._measurement == "invocations" and r._field == "count")
	|> keep(columns: ["HashFunction", "_value"])
    |> group(columns: ["HashFunction"])
    |> sum()
	|> map(fn: (r) => ({ r with _value: float(v: r._value) }))
	|> group()
    |> set(key: "metric", value: "total_invocations")

// 2. Calculate average execution duration for each function.
avg_duration_by_func = from(bucket: "${bucket}")
    |> range(start: ${start}, stop: ${stop})
    |> filter(fn: (r) => r._measurement == "durations" and r._field == "Average")
	|> keep(columns: ["HashFunction", "_value"])
    |> group(columns: ["HashFunction"])
    |> mean()
	|> group()
    |> set(key: "metric", value: "avg_duration")

// 3. Union and pivot the two function-level streams.
union(tables: [total_invocations_by_func, avg_duration_by_func])
    |> pivot(
        rowKey: ["HashFunction"],
        columnKey: ["metric"],
        valueColumn: "_value"
    )
    |> filter(fn: (r) => exists r.total_invocations and exists r.avg_duration)
    // 4. Calculate the "Workload" score, which serves as the importance score.
    |> map(fn: (r) => ({
        r with
        // A function's importance is its total workload.
        importance_score: r.total_invocations * r.avg_duration
    }))
    // 5. Sort to find the most important functions.
    |> top(n: ${top_n}, columns: ["importance_score"])
