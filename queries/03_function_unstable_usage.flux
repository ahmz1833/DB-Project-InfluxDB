// Query 3: Function Usage Stability Analysis
// Identify functions with highly variable invocation patterns

from(bucket: "${bucket}")
  |> range(start: ${start}, stop: ${stop})
  |> filter(fn: (r) => r._measurement == "invocations" and r._field == "count")
  |> aggregateWindow(every: 1h, fn: mean, createEmpty: false)
  |> group(columns: ["HashFunction"])
  |> reduce(
      identity: {count: 0.0, sum: 0.0, sumsq: 0.0},
      fn: (r, accumulator) => ({
          count: accumulator.count + 1.0,
          sum: accumulator.sum + float(v: r._value),
          sumsq: accumulator.sumsq + float(v: r._value) * float(v: r._value)
      })
  )
  |> map(fn: (r) => {
      mean = r.sum / r.count
      variance = (r.sumsq / r.count) - (mean * mean)
      cv2 = if mean > 0.0 and variance > 0.0 then variance / (mean * mean) else 0.0
      return {HashFunction: r.HashFunction, mean: mean, variance: variance, cv2: cv2}
  })
  |> group()
  |> top(n: ${top_n}, columns: ["cv2"])
