package store

import (
	"context"
	"fmt"
	"sort"
	"time"
)

// Stats aggregates job counts, throughput and a short timeline for the
// dashboard and the Prometheus collector.
func (s *Store) Stats(ctx context.Context) (*Stats, error) {
	st := &Stats{
		Totals:      map[string]int64{},
		Queues:      []QueueStats{},
		Timeline:    []ThroughputPoint{},
		GeneratedAt: time.Now().UTC(),
	}

	rows, err := s.pool.Query(ctx, `SELECT state, count(*) FROM jobs GROUP BY state`)
	if err != nil {
		return nil, fmt.Errorf("totals: %w", err)
	}
	for rows.Next() {
		var state string
		var n int64
		if err := rows.Scan(&state, &n); err != nil {
			rows.Close()
			return nil, err
		}
		st.Totals[state] = n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	queues, err := s.ListQueues(ctx)
	if err != nil {
		return nil, err
	}
	for _, q := range queues {
		st.Queues = append(st.Queues, QueueStats{Name: q.Name, Counts: q.Counts})
	}

	var avgRun *float64
	err = s.pool.QueryRow(ctx, `SELECT
			count(*) FILTER (WHERE created_at > now() - interval '1 minute'),
			count(*) FILTER (WHERE state = 'completed' AND finished_at > now() - interval '1 minute'),
			count(*) FILTER (WHERE state = 'dead' AND finished_at > now() - interval '1 minute'),
			count(*) FILTER (WHERE state = 'failed' AND finished_at > now() - interval '1 minute'),
			count(*) FILTER (WHERE state = 'completed' AND finished_at > now() - interval '5 minutes'),
			AVG(EXTRACT(EPOCH FROM (finished_at - started_at)) * 1000)
				FILTER (WHERE state = 'completed' AND finished_at > now() - interval '5 minutes')
		FROM jobs`,
	).Scan(&st.Throughput.EnqueuedLastMinute, &st.Throughput.CompletedLastMinute, &st.Throughput.DeadLastMinute,
		&st.Throughput.FailedLastMinute, &st.Throughput.CompletedLast5Min, &avgRun)
	if err != nil {
		return nil, fmt.Errorf("throughput: %w", err)
	}
	st.Throughput.AvgRunMS = avgRun

	brows, err := s.pool.Query(ctx, `SELECT to_timestamp(floor(extract(epoch FROM finished_at) / 5) * 5) AS bucket,
			state, count(*)
		FROM jobs
		WHERE finished_at > now() - interval '5 minutes' AND state IN ('completed', 'dead', 'failed')
		GROUP BY 1, 2 ORDER BY 1`)
	if err != nil {
		return nil, fmt.Errorf("timeline: %w", err)
	}
	defer brows.Close()
	buckets := map[int64]*ThroughputPoint{}
	for brows.Next() {
		var bucket time.Time
		var state string
		var n int64
		if err := brows.Scan(&bucket, &state, &n); err != nil {
			return nil, err
		}
		key := bucket.Unix()
		pt, ok := buckets[key]
		if !ok {
			pt = &ThroughputPoint{Time: bucket.UTC()}
			buckets[key] = pt
		}
		switch state {
		case StateCompleted:
			pt.Completed = n
		case StateDead:
			pt.Dead = n
		case StateFailed:
			pt.Failed = n
		}
	}
	if err := brows.Err(); err != nil {
		return nil, err
	}
	keys := make([]int64, 0, len(buckets))
	for k := range buckets {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	for _, k := range keys {
		st.Timeline = append(st.Timeline, *buckets[k])
	}

	workers, err := s.ActiveWorkerCount(ctx, ActiveWindow)
	if err != nil {
		return nil, fmt.Errorf("active workers: %w", err)
	}
	st.Workers = workers
	return st, nil
}
