// Query 7: Find applications with high memory but low usage.

// 1. Calculate the average allocated memory for each app.
avg_memory_by_app = from(bucket: "${bucket}")
	|> range(start: ${start}, stop: ${stop})
	|> filter(fn: (r) => r._measurement == "memory" and r._field == "AverageAllocatedMb")
	|> keep(columns: ["HashApp", "_value"])
	|> group(columns: ["HashApp"])
	|> mean()
	|> group()
	|> set(key: "metric", value: "avg_memory")

// 2. Calculate the total invocations for each app.
total_invocations_by_app = from(bucket: "${bucket}")
	|> range(start: ${start}, stop: ${stop})
	|> filter(fn: (r) => r._measurement == "invocations" and r._field == "count")
	|> keep(columns: ["HashApp", "_value"])
	|> group(columns: ["HashApp"])
	|> sum()
	|> map(fn: (r) => ({r with _value: float(v: r._value)}))
	|> group()
	|> set(key: "metric", value: "total_invocations")

// 3. Calculate the average execution duration for each app.
avg_duration_by_app = from(bucket: "${bucket}")
	|> range(start: ${start}, stop: ${stop})
	|> filter(fn: (r) => r._measurement == "durations" and r._field == "Average")
	|> keep(columns: ["HashApp", "_value"])
	|> group(columns: ["HashApp"])
	|> mean()
	|> group()
	|> set(key: "metric", value: "avg_duration")

// 4. Union and pivot the three streams.
union(tables: [avg_memory_by_app, total_invocations_by_app, avg_duration_by_app])
	|> pivot(
		rowKey: ["HashApp"],
		columnKey: ["metric"],
		valueColumn: "_value"
	)
	// Filter out apps with negligible invocations or duration to avoid skewed scores.
	|> filter(fn: (r) => exists r.avg_memory and exists r.total_invocations and exists r.avg_duration)
	// Calculate the workload and the final inefficiency score.
	|> map(fn: (r) => {
		total_invocations = if exists r.total_invocations then r.total_invocations else 0.0
		avg_duration = if exists r.avg_duration then r.avg_duration else 0.0
		
		return {
			r with
			total_workload: total_invocations * avg_duration,
			// Higher score = more memory per unit of work = more inefficient.
			inefficiency_score: r.avg_memory / (total_invocations * avg_duration + 1.0)
		}
	})
	// Sort by the score to find the best candidates for downsizing.
	|> sort(columns: ["inefficiency_score"], desc: true)
