// Query 4: Invocations vs Duration Correlation Analysis
// Analyze the relationship between function invocations and execution duration

dur_labeled = from(bucket:"${bucket}")
  |> range(start:${start}, stop:${stop})
  |> filter(fn: (r) => r._measurement == "durations" and r._field == "Average")
  |> keep(columns:["HashFunction","_value"])
  |> group(columns:["HashFunction"])
  |> mean(column:"_value")
  // Label this stream's values as "avg_duration"
  |> set(key: "_field", value: "avg_duration")

inv_labeled = from(bucket:"${bucket}")
  |> range(start:${start}, stop:${stop})
  |> filter(fn: (r) => r._measurement == "invocations" and r._field == "count")
  |> keep(columns:["HashFunction","_value"])
  |> group(columns:["HashFunction"])
  |> sum(column:"_value")
  // Convert to float to match duration data type
  |> map(fn: (r) => ({r with _value: float(v: r._value)}))
  // Label this stream's values as "total_invocations"
  |> set(key: "_field", value: "total_invocations")

// Union the two labeled streams together. This is a fast operation.
union(tables: [dur_labeled, inv_labeled])
    // Pivot the combined data to create the final table.
    |> pivot(
        rowKey: ["HashFunction"],
        columnKey: ["_field"],
        valueColumn: "_value"
    )
    |> group()
