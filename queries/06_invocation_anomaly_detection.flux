// Query 6: Find functions with an abnormally high invocation count.

// 1. Calculate the MAX daily invocations for each function.
// This is the first stream of data.
max_daily_invocations = from(bucket: "${bucket}")
    |> range(start: ${start}, stop: ${stop})
    |> filter(fn: (r) => r._measurement == "invocations" and r._field == "count")
    |> aggregateWindow(every: 1d, fn: sum)
	|> map(fn: (r) => ({r with _value: float(v: r._value)}))
	|> keep(columns: ["HashFunction", "_value", "_time"])
	|> group(columns: ["HashFunction"])
	|> max()
	// Label this stream's values as "max_daily_count"
	|> set(key: "metric", value: "max_daily_count")

// 2. Calculate the OVERALL average for each function.
// This is the second stream of data.
overall_average = from(bucket: "${bucket}")
    |> range(start: ${start}, stop: ${stop})
    |> filter(fn: (r) => r._measurement == "invocations" and r._field == "count")
    |> aggregateWindow(every: 1d, fn: sum)
	|> map(fn: (r) => ({r with _value: float(v: r._value)}))
	|> keep(columns: ["HashFunction", "_value", "_time"])
	|> group(columns: ["HashFunction"])
	|> mean()
	// Label this stream's values as "overall_avg"
	|> set(key: "metric", value: "overall_avg")

// 3. Union the two streams together.
union(tables: [max_daily_invocations, overall_average])
	// 4. Pivot the combined data to create the final table.
	|> pivot(
		rowKey: ["HashFunction"],
		columnKey: ["metric"],
		valueColumn: "_value"
	)
	|> filter(fn: (r) => exists r.max_daily_count and exists r.overall_avg)
	|> map(fn: (r) => ({ r with ratio: r.max_daily_count / r.overall_avg }))
	// 5. Identify functions where the max daily count is more than 2x the overall average.
	|> filter(fn: (r) => r.ratio > 2.0)
	|> group()
	|> sort(columns: ["ratio"], desc: true)
