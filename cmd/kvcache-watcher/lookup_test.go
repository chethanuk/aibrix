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

package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

const testTotalSlots = 64

type failingLookup struct {
	InfiniStoreBackend
	broken map[string]bool
}

func (b failingLookup) ExtractIP(ctx context.Context, pod *corev1.Pod) (string, error) {
	if b.broken[pod.Name] {
		return "", errors.New("lookup failed")
	}
	return b.InfiniStoreBackend.ExtractIP(ctx, pod)
}

func cachePod(name, ip string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "default",
			Labels: map[string]string{
				KVCacheLabelKeyIdentifier: "kvcache",
				KVCacheLabelKeyRole:       KVCacheLabelValueRoleCache,
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip},
	}
}

// newSync publishes a version 3 list and returns a sync that reports the list left in Redis.
func newSync(t *testing.T, broken map[string]bool, pods ...*corev1.Pod) func() (ClusterNodes, error) {
	t.Helper()
	setFlag(t, &consistentHashingTotalSlots, testTotalSlots)
	setFlag(t, &consistentHashingVirtualNodeCount, 4)

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	old, err := json.Marshal(ClusterNodes{
		Nodes:   []NodeInfo{{Name: "previous", Addr: "10.0.0.9", Slots: []SlotRange{{Start: 0, End: testTotalSlots - 1}}}},
		Version: 3,
	})
	require.NoError(t, err)
	require.NoError(t, mr.Set(InfiniStoreRedisNodeMemberKey, string(old)))

	informer := cache.NewSharedIndexInformer(&cache.ListWatch{}, &corev1.Pod{}, 0,
		cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, pod := range pods {
		require.NoError(t, informer.GetStore().Add(pod))
	}

	return func() (ClusterNodes, error) {
		syncErr := syncPods(context.Background(), rdb, informer, "kvcache", failingLookup{broken: broken})
		raw, err := mr.Get(InfiniStoreRedisNodeMemberKey)
		require.NoError(t, err)
		var got ClusterNodes
		require.NoError(t, json.Unmarshal([]byte(raw), &got))
		return got, syncErr
	}
}

func TestSyncPodsWhenAPodIPLookupFails(t *testing.T) {
	for _, tc := range []struct {
		name        string
		broken      map[string]bool
		noIP        string
		wantAddrs   map[string]string
		wantVersion int64
		wantErr     string
		wantSkipped float64
	}{
		{
			name:        "no pod fails",
			wantAddrs:   map[string]string{"kvcache-0": "10.0.0.1", "kvcache-1": "10.0.0.2", "kvcache-2": "10.0.0.3"},
			wantVersion: 4,
		},
		{
			name:        "one pod keeps failing",
			broken:      map[string]bool{"kvcache-1": true},
			wantAddrs:   map[string]string{"kvcache-0": "10.0.0.1", "kvcache-2": "10.0.0.3"},
			wantVersion: 4,
			wantErr:     "kvcache-1: lookup failed",
		},
		{
			name:        "one pod has no address",
			noIP:        "kvcache-1",
			wantAddrs:   map[string]string{"kvcache-0": "10.0.0.1", "kvcache-2": "10.0.0.3"},
			wantVersion: 4,
			wantErr:     "kvcache-1: pod has no IP",
		},
		{
			name:        "every pod fails",
			broken:      map[string]bool{"kvcache-0": true, "kvcache-1": true, "kvcache-2": true},
			wantAddrs:   map[string]string{"previous": "10.0.0.9"},
			wantVersion: 3,
			wantErr:     "lookup failed",
			wantSkipped: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pods := []*corev1.Pod{
				cachePod("kvcache-0", "10.0.0.1"),
				cachePod("kvcache-1", "10.0.0.2"),
				cachePod("kvcache-2", "10.0.0.3"),
			}
			for _, pod := range pods {
				if pod.Name == tc.noIP {
					pod.Status.PodIP = ""
				}
			}
			sync := newSync(t, tc.broken, pods...)
			skipped := metadataUpdateSkippedCounter.WithLabelValues("kvcache")
			skippedBefore := testutil.ToFloat64(skipped)

			// The second sync finds the list unchanged and must still report the failure.
			for range 2 {
				got, err := sync()

				addrs := map[string]string{}
				owners := make([]int, testTotalSlots)
				for _, node := range got.Nodes {
					addrs[node.Name] = node.Addr
					for _, r := range node.Slots {
						for slot := r.Start; slot <= r.End; slot++ {
							owners[slot]++
						}
					}
				}
				assert.Equal(t, tc.wantAddrs, addrs)
				assert.Equal(t, tc.wantVersion, got.Version)
				for slot, n := range owners {
					assert.Equal(t, 1, n, "published owners of slot %d", slot)
				}
				if tc.wantErr != "" {
					assert.ErrorContains(t, err, tc.wantErr, "the error makes the queue retry")
				} else {
					assert.NoError(t, err)
				}
			}
			assert.Equal(t, tc.wantSkipped, testutil.ToFloat64(skipped)-skippedBefore)
		})
	}
}
