package main

import (
	"context"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"sidecar.local/loop/pb"
)

// Direct uses gRPC only to trigger a whole run and return aggregate statistics.
// Neither the local corpus read nor the control RPC is in the timed interval.
func (srv server) Direct(ctx context.Context, req *pb.Setup) (*pb.Stats, error) {
	src, err := os.ReadFile("/tmp/events.bin")
	if err != nil {
		return nil, err
	}
	n, size := int(req.Count), int(req.Size)
	if n < 1 || n > 1000000 || size < 128 || size > 4096 || len(src) != n*size || req.SchemaId == 0 || srv.produce == nil {
		return nil, fmt.Errorf("invalid setup")
	}
	lat := make([]int64, n)
	credits := make(chan struct{}, 8192)
	var wg sync.WaitGroup
	var once sync.Once
	var failure error
	start := time.Now()
	for i := 0; i < n; i++ {
		select {
		case credits <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		wg.Add(1)
		begin := time.Now()
		key, value := record(uint32(i), req.SchemaId, src[i*size:(i+1)*size])
		srv.produce(ctx, key, value, func(err error) {
			if err != nil {
				once.Do(func() { failure = err })
			}
			lat[i] = time.Since(begin).Microseconds()
			<-credits
			wg.Done()
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	if failure != nil {
		return nil, failure
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	return &pb.Stats{Rate: int64(n) * 1e9 / elapsed.Nanoseconds(), P50: lat[(n-1)*50/100], P95: lat[(n-1)*95/100], P99: lat[(n-1)*99/100]}, nil
}
