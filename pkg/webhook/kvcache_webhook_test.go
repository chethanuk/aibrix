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

package webhook

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	orchestrationv1alpha1 "github.com/vllm-project/aibrix/api/orchestration/v1alpha1"
	"github.com/vllm-project/aibrix/pkg/constants"
)

func TestKVCacheValidateUpdate_Backend(t *testing.T) {
	const invalid = "unsupported_backend"
	tests := map[string]struct {
		oldBackend  string
		newBackend  string
		expectError bool
	}{
		"valid to invalid":           {oldBackend: constants.KVCacheBackendVineyard, newBackend: invalid, expectError: true},
		"unset to invalid":           {newBackend: invalid, expectError: true},
		"invalid to another invalid": {oldBackend: invalid, newBackend: "redis", expectError: true},
		"valid to valid":             {oldBackend: constants.KVCacheBackendVineyard, newBackend: constants.KVCacheBackendHPKV},
		"invalid to valid":           {oldBackend: invalid, newBackend: constants.KVCacheBackendVineyard},
		// An object already stored with an invalid backend must stay updatable, e.g.
		// so its finalizers can be removed.
		"unchanged invalid": {oldBackend: invalid, newBackend: invalid},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			newKVCache := func(backend string) *orchestrationv1alpha1.KVCache {
				kvcache := &orchestrationv1alpha1.KVCache{ObjectMeta: metav1.ObjectMeta{Name: "kvcache", Namespace: "default"}}
				if backend != "" {
					kvcache.Annotations = map[string]string{constants.KVCacheLabelKeyBackend: backend}
				}
				return kvcache
			}
			oldKVCache, updated := newKVCache(tc.oldBackend), newKVCache(tc.newBackend)
			oldKVCache.Finalizers = []string{"example.com/finalizer"}
			updated.Labels = map[string]string{"team": "serving"}

			_, err := (&KVCacheCustomValidator{}).ValidateUpdate(context.Background(), oldKVCache, updated)
			if tc.expectError {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "invalid backend")
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
