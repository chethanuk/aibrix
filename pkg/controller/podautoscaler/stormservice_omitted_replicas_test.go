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

package podautoscaler

import (
	"context"
	"strings"
	"testing"

	autoscalingv1alpha1 "github.com/vllm-project/aibrix/api/autoscaling/v1alpha1"
	orchestrationv1alpha1 "github.com/vllm-project/aibrix/api/orchestration/v1alpha1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// spec.replicas of a StormService is optional and documented to default to 1,
// so for KPA and APA leaving it out must scale the same way as writing 1.
func TestPodAutoscalerScalesStormServiceWithReplicasOmitted(t *testing.T) {
	for _, tc := range []struct {
		name     string
		strategy autoscalingv1alpha1.ScalingStrategyType
		replicas *int32
	}{
		{name: "APA, replicas written as 1", strategy: autoscalingv1alpha1.APA, replicas: ptr.To(int32(1))},
		{name: "APA, replicas omitted", strategy: autoscalingv1alpha1.APA},
		{name: "KPA, replicas written as 1", strategy: autoscalingv1alpha1.KPA, replicas: ptr.To(int32(1))},
		{name: "KPA, replicas omitted", strategy: autoscalingv1alpha1.KPA},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			gvk := orchestrationv1alpha1.SchemeGroupVersion.WithKind("StormService")

			pa := stabilityPodAutoscaler(tc.strategy)
			pa.Spec.ScaleTargetRef.APIVersion = gvk.GroupVersion().String()
			pa.Spec.ScaleTargetRef.Kind = gvk.Kind
			pa.Spec.ScaleTargetRef.Name = "storm"
			pa.Spec.MaxReplicas = 5

			h := newStatusStabilityHarness(t, pa)
			if err := orchestrationv1alpha1.AddToScheme(h.reconciler.Scheme); err != nil {
				t.Fatal(err)
			}
			mapper := apimeta.NewDefaultRESTMapper([]schema.GroupVersion{gvk.GroupVersion()})
			mapper.Add(gvk, apimeta.RESTScopeNamespace)
			h.reconciler.Mapper = mapper
			h.reconciler.workloadScaleClient = NewWorkloadScale(h.client, mapper)
			scaler := &fakeAutoScaler{result: &ReplicaComputeResult{DesiredReplicas: 3, Valid: true}}
			h.reconciler.autoScaler = scaler

			ss := buildStormService(ns, "storm", "worker", nil)
			ss.Spec.Replicas = tc.replicas
			ss.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "storm"}}
			if err := h.client.Create(ctx, ss); err != nil {
				t.Fatal(err)
			}

			if _, err := h.reconcile(); err != nil {
				t.Errorf("Reconcile error = %v", err)
			}
			got := &orchestrationv1alpha1.StormService{}
			if err := h.client.Get(ctx, client.ObjectKeyFromObject(ss), got); err != nil {
				t.Fatal(err)
			}
			if n := got.Spec.ResolvedReplicas(); n != 3 {
				t.Errorf("StormService has %d replicas after the autoscaler asked for 3; AbleToScale = %+v",
					n, apimeta.FindStatusCondition(h.latest().Status.Conditions, "AbleToScale"))
			}
			if scaler.lastRequest == nil || scaler.lastRequest.CurrentReplicas != 1 {
				t.Errorf("scaling request = %+v, want one starting from 1 replica", scaler.lastRequest)
			}
			if n := h.latest().Status.ActualScale; n != 1 {
				t.Errorf("status.actualScale = %d, want the starting count 1", n)
			}
		})
	}
}

// Only a StormService gets the default of 1 when spec.replicas is missing. Every other
// target still reports an error, and so does a StormService with a malformed value.
func TestGetCurrentReplicasFromScaleMissingOrMalformedReplicas(t *testing.T) {
	const (
		stormAPIVersion = "orchestration.aibrix.ai/v1alpha1"
		stormKind       = "StormService"
		wrongType       = "failed to get 'replicas'"
		notFound        = "field was not found"
		malformed       = "malformed-value"
	)
	for _, tc := range []struct {
		name       string
		apiVersion string
		kind       string
		spec       any
		want       int32
		wantErr    string
	}{
		{name: "StormService omitted", apiVersion: stormAPIVersion, kind: stormKind, spec: map[string]any{}, want: 1},
		{name: "StormService zero", apiVersion: stormAPIVersion, kind: stormKind, spec: map[string]any{"replicas": int64(0)}, want: 0},
		{name: "StormService three", apiVersion: stormAPIVersion, kind: stormKind, spec: map[string]any{"replicas": int64(3)}, want: 3},
		{name: "StormService string", apiVersion: stormAPIVersion, kind: stormKind, spec: map[string]any{"replicas": malformed}, wantErr: wrongType},
		{name: "StormService spec is not an object", apiVersion: stormAPIVersion, kind: stormKind, spec: malformed, wantErr: wrongType},
		{name: "StormService spec is null", apiVersion: stormAPIVersion, kind: stormKind, spec: nil, wantErr: notFound},
		{name: "Deployment omitted", apiVersion: "apps/v1", kind: "Deployment", spec: map[string]any{}, wantErr: notFound},
		{name: "RayClusterFleet omitted", apiVersion: stormAPIVersion, kind: "RayClusterFleet", spec: map[string]any{}, wantErr: notFound},
		{name: "StormService of another group omitted", apiVersion: "example.com/v1", kind: stormKind, spec: map[string]any{}, wantErr: notFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scale := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": tc.apiVersion, "kind": tc.kind, "spec": tc.spec,
			}}
			got, err := NewWorkloadScale(nil, nil).GetCurrentReplicasFromScale(
				context.Background(), &autoscalingv1alpha1.PodAutoscaler{}, scale)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error = %v, want one containing %q", err, tc.wantErr)
				}
				// The error is stored in a status condition, which has a length limit.
				if strings.Contains(err.Error(), malformed) {
					t.Errorf("error %q repeats the value from the object", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if want := (ReplicaCounts{Configured: tc.want, Observed: tc.want}); got != want {
				t.Errorf("counts = %+v, want %+v", got, want)
			}
		})
	}
}
