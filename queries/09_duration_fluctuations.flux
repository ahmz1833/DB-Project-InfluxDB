// Query 9: Identify functions with high fluctuation in execution duration.

// 1. Get the 75th percentile average duration for each function.
p75_durations = from(bucket: "${bucket}")
    |> range(start: ${start}, stop: ${stop})
    |> filter(fn: (r) => r._measurement == "durations" and r._field == "percentile_Average_75")
	|> keep(columns: ["HashFunction", "_value"])
    |> group(columns: ["HashFunction"])
    |> mean() // Get the average P75 over the 14-day period.
	|> group()
    |> set(key: "metric", value: "p75_duration")

// 2. Get the 99th percentile average duration for each function.
p99_durations = from(bucket: "${bucket}")
    |> range(start: ${start}, stop: ${stop})
    |> filter(fn: (r) => r._measurement == "durations" and r._field == "percentile_Average_99")
	|> keep(columns: ["HashFunction", "_value"])
    |> group(columns: ["HashFunction"])
    |> mean() // Get the average P99 over the 14-day period.
	|> group()
    |> set(key: "metric", value: "p99_duration")

// 3. Union and pivot the two streams.
union(tables: [p75_durations, p99_durations])
    |> pivot(
        rowKey: ["HashFunction"],
        columnKey: ["metric"],
        valueColumn: "_value"
    )
    |> filter(fn: (r) => exists r.p75_duration and exists r.p99_duration)
    // 4. Calculate the fluctuation (the difference between P99 and P75).
    |> map(fn: (r) => ({
        r with
        fluctuation: r.p99_duration - r.p75_duration
    }))
    // 5. Sort to find the functions with the highest fluctuation first.
    |> sort(columns: ["fluctuation"], desc: true)
