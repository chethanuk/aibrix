/*
Copyright 2026 The Aibrix Team.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
package cache

import (
	"encoding/json"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// Requests that arrive while a trace window is written must neither crash nor go missing:
// the windows written to Redis have to add up to exactly what the callers reported.
func TestRequestTraceRolloverUnderConcurrentRequests(t *testing.T) {
	const (
		workers   = 16
		models    = 8
		rollovers = 2000
	)
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := InitWithRequestTrace(NewForTest())
	store.redisClient = client

	var added, traced atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				model := fmt.Sprintf("m%d", i%models)
				term := store.AddRequestCount(nil, "r", model)
				added.Add(1)
				store.DumpRequestTrace(model)
				if i%3 == 0 {
					store.DoneRequestCount(nil, "r", model, term)
				} else {
					store.DoneRequestTrace(nil, "r", model, 1, 1, term)
					traced.Add(1)
				}
			}
		}()
	}
	for round := 0; round < rollovers; round++ {
		for atomic.LoadInt32(&store.numRequestsTraces) == 0 {
			runtime.Gosched() // roll over only windows that hold requests
		}
		store.writeRequestTraceToStorage(int64(round))
	}
	close(stop)
	wg.Wait()
	store.writeRequestTraceToStorage(rollovers) // the last, still open window

	var gotAdded, gotTraced int64
	for _, key := range mr.Keys() {
		value, err := mr.Get(key)
		require.NoError(t, err)
		var window map[string]int64
		require.NoError(t, json.Unmarshal([]byte(value), &window))
		gotAdded += window[MetaKeyTotalRequests.ToString()]
		gotTraced += window["0:0"] // log2(1):log2(1)
	}
	t.Logf("requests=%d windows=%d", added.Load(), len(mr.Keys()))
	require.Equal(t, added.Load(), gotAdded, "requests in the written windows")
	require.Equal(t, traced.Load(), gotTraced, "completed requests in the written windows")
	require.Zero(t, atomic.LoadInt32(&store.numRequestsTraces), "open windows after the last write")
}
