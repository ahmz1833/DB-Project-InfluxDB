// Query 5: Aggregate metrics by owner to find the most resource-intensive ones.

// 1. Calculate total invocations for each owner.
total_invocations_by_owner = from(bucket: "${bucket}")
	|> range(start: ${start}, stop: ${stop})
	|> filter(fn: (r) => r._measurement == "invocations" and r._field == "count")
	|> keep(columns: ["HashOwner", "_value", "_field"])
	|> group(columns: ["HashOwner"])
	|> sum()
	|> group()
	|> map(fn: (r) => ({r with _value: float(v: r._value), _field: "total_invocations"}))

// 2. Calculate the average execution duration for each owner.
avg_duration_by_owner = from(bucket: "${bucket}")
	|> range(start: ${start}, stop: ${stop})
	|> filter(fn: (r) => r._measurement == "durations" and r._field == "Average")
	|> keep(columns: ["HashOwner", "_value", "_field"])
	|> group(columns: ["HashOwner"])
	|> mean()
	|> group()
	|> map(fn: (r) => ({r with _field: "avg_duration_ms"}))

// 3. Calculate the average allocated memory for each owner.
avg_memory_by_owner = from(bucket: "${bucket}")
	|> range(start: ${start}, stop: ${stop})
	|> filter(fn: (r) => r._measurement == "memory" and r._field == "AverageAllocatedMb")
	|> keep(columns: ["HashOwner", "_value", "_field"])
	|> group(columns: ["HashOwner"])
	|> mean()
	|> group()
	|> map(fn: (r) => ({r with _field: "avg_allocated_memory_mb"}))

// 4. Union all three streams together.
union(tables: [total_invocations_by_owner, avg_duration_by_owner, avg_memory_by_owner])
	// 5. Pivot the data to create the final summary table.
	|> pivot(
		rowKey: ["HashOwner"],
		columnKey: ["_field"],
		valueColumn: "_value"
	)
	|> filter(fn: (r) => exists r.avg_duration_ms and exists r.avg_allocated_memory_mb and exists r.total_invocations)
	|> sort(columns: ["avg_duration_ms"], desc: true)
