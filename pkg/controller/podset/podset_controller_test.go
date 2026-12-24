/*
Copyright 2025 The Aibrix Team.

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

package podset

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicFake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientFake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	orchestrationv1alpha1 "github.com/vllm-project/aibrix/api/orchestration/v1alpha1"
	aibrixconst "github.com/vllm-project/aibrix/pkg/constants"
	"github.com/vllm-project/aibrix/pkg/controller/constants"
)

func TestCreatePodFromTemplate_EnvOrder(t *testing.T) {
	// Create a podSet with podGroupSize: 2
	podSet := &orchestrationv1alpha1.PodSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-podset",
			Namespace: "test-namespace",
			Labels: map[string]string{
				constants.StormServiceNameLabelKey: "test-service",
			},
		},
		Spec: orchestrationv1alpha1.PodSetSpec{
			PodGroupSize: 2,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{
						{
							Name: "init-container",
							Env: []corev1.EnvVar{
								{Name: "INIT_USER_VAR", Value: "init-value"},
							},
						},
					},
					Containers: []corev1.Container{
						{
							Name: "test-container",
							Env: []corev1.EnvVar{
								{Name: "USER_VAR_Z", Value: "value-z"},
								{Name: "USER_VAR_A", Value: "value-a"},
							},
						},
					},
				},
			},
		},
	}
	scheme := runtime.NewScheme()
	reconciler := &PodSetReconciler{
		Client:        clientFake.NewClientBuilder().Build(),
		Scheme:        scheme,
		EventRecorder: &record.FakeRecorder{},
		DynamicClient: dynamicFake.NewSimpleDynamicClient(scheme),
	}

	// Call createPodFromTemplate with podIndex 0
	pod, err := reconciler.createPodFromTemplate(podSet, 0)
	assert.NoError(t, err, "createPodFromTemplate should not return error")
	assert.NotNil(t, pod, "pod should not be nil")

	// Verify container count
	assert.Len(t, pod.Spec.Containers, 1, "pod should have one container")
	container := &pod.Spec.Containers[0]

	// Define built-in environment variables
	builtInEnvNames := []string{
		constants.PodSetNameEnvKey,
		constants.PodSetIndexEnvKey,
		constants.PodSetSizeEnvKey,
	}

	// Verify environment variables count
	expectedEnvCount := len(builtInEnvNames) + 2 // 3 built-in + 2 user-defined
	assert.Equal(t, expectedEnvCount, len(container.Env), "container should have correct number of env vars")

	// Verify built-in env vars are at the beginning
	for i := 0; i < len(builtInEnvNames); i++ {
		assert.Equal(t, builtInEnvNames[i], container.Env[i].Name, "Built-in env var should be at the beginning")
	}

	// Verify user-defined env vars maintain their order
	userEnvStartIndex := len(builtInEnvNames)
	expectedUserEnvOrder := []string{"USER_VAR_Z", "USER_VAR_A"}
	for i, expectedName := range expectedUserEnvOrder {
		actualIndex := userEnvStartIndex + i
		assert.Less(t, actualIndex, len(container.Env), "should have enough user-defined env vars")
		assert.Equal(t, expectedName, container.Env[actualIndex].Name, "User-defined env var should maintain original order")
	}

	// Verify InitContainers have built-in env vars at the beginning
	assert.Len(t, pod.Spec.InitContainers, 1, "pod should have one init container")
	initContainer := &pod.Spec.InitContainers[0]
	expectedInitEnvCount := len(builtInEnvNames) + 1 // 3 built-in + 1 user-defined
	assert.Equal(t, expectedInitEnvCount, len(initContainer.Env), "init container should have correct number of env vars")
	// Verify built-in env vars are at the beginning of init container
	for i := 0; i < len(builtInEnvNames); i++ {
		assert.Equal(t, builtInEnvNames[i], initContainer.Env[i].Name, "Built-in env var should be at the beginning of init container")
	}
	// Verify user-defined env var in init container
	assert.Equal(t, "INIT_USER_VAR", initContainer.Env[len(builtInEnvNames)].Name, "User-defined env var should be present in init container")
	assert.Equal(t, "init-value", initContainer.Env[len(builtInEnvNames)].Value, "User-defined env var value should be preserved in init container")
}

func TestCreatePodFromTemplate_EnvConflict(t *testing.T) {
	// Create a podSet with podGroupSize: 2 and conflicting env vars
	podSet := &orchestrationv1alpha1.PodSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-podset",
			Namespace: "test-namespace",
			Labels: map[string]string{
				constants.StormServiceNameLabelKey: "test-service",
			},
		},
		Spec: orchestrationv1alpha1.PodSetSpec{
			PodGroupSize: 2,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name: "test-container",
							Env: []corev1.EnvVar{
								{Name: constants.PodSetNameEnvKey, Value: "user-override"}, // Conflict with built-in
								{Name: "USER_VAR", Value: "value"},                         // Non-conflicting
								{Name: constants.PodSetSizeEnvKey, Value: "999"},           // Conflict with built-in
							},
						},
					},
				},
			},
		},
	}
	scheme := runtime.NewScheme()
	reconciler := &PodSetReconciler{
		Client:        clientFake.NewClientBuilder().Build(),
		Scheme:        scheme,
		EventRecorder: &record.FakeRecorder{},
		DynamicClient: dynamicFake.NewSimpleDynamicClient(scheme),
	}

	// Call createPodFromTemplate with podIndex 0
	pod, err := reconciler.createPodFromTemplate(podSet, 0)
	assert.NoError(t, err, "createPodFromTemplate should not return error")
	assert.NotNil(t, pod, "pod should not be nil")

	// Verify container count
	assert.Len(t, pod.Spec.Containers, 1, "pod should have one container")
	container := &pod.Spec.Containers[0]

	// Define built-in environment variables
	builtInEnvNames := []string{
		constants.PodSetNameEnvKey,
		constants.PodSetIndexEnvKey,
		constants.PodSetSizeEnvKey,
	}

	// Verify environment variables count
	expectedEnvCount := len(builtInEnvNames) + 1 // 3 built-in + 1 non-conflicting user-defined
	assert.Equal(t, expectedEnvCount, len(container.Env), "container should have correct number of env vars")

	// Verify built-in env vars are at the beginning and not overridden
	for i := 0; i < len(builtInEnvNames); i++ {
		assert.Equal(t, builtInEnvNames[i], container.Env[i].Name, "Built-in env var should be at the beginning")
	}

	// Only non-conflicting user-defined env var should be present
	env := container.Env[len(builtInEnvNames)]
	assert.NotNil(t, env, "should have non-conflicting user-defined env var")
	assert.Equal(t, "USER_VAR", env.Name, "Only non-conflicting user-defined env var should be present")
	assert.Equal(t, "value", env.Value, "User-defined env var value should be preserved")
}

func TestCreatePodFromTemplate_VolcanoSchedulingMetadata(t *testing.T) {
	podSet := &orchestrationv1alpha1.PodSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-podset",
			Namespace: "test-namespace",
			Labels: map[string]string{
				constants.StormServiceNameLabelKey:         "test-service",
				constants.VolcanoPodGroupNameAnnotationKey: "test-podset",
				constants.VolcanoTaskSpecKey:               "prefill",
			},
			Annotations: map[string]string{
				constants.VolcanoPodGroupNameAnnotationKey: "test-podset",
				constants.VolcanoTaskSpecKey:               "prefill",
			},
		},
		Spec: orchestrationv1alpha1.PodSetSpec{
			PodGroupSize: 2,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "test-container"}},
				},
			},
		},
	}
	scheme := runtime.NewScheme()
	reconciler := &PodSetReconciler{
		Client:        clientFake.NewClientBuilder().Build(),
		Scheme:        scheme,
		EventRecorder: &record.FakeRecorder{},
		DynamicClient: dynamicFake.NewSimpleDynamicClient(scheme),
	}

	pod, err := reconciler.createPodFromTemplate(podSet, 0)

	assert.NoError(t, err)
	assert.Equal(t, "volcano", pod.Spec.SchedulerName)
	assert.Equal(t, "test-podset", pod.Labels[constants.VolcanoPodGroupNameAnnotationKey])
	assert.Equal(t, "test-podset", pod.Annotations[constants.VolcanoPodGroupNameAnnotationKey])
	assert.Equal(t, "prefill", pod.Labels[constants.VolcanoTaskSpecKey])
	assert.Equal(t, "prefill", pod.Annotations[constants.VolcanoTaskSpecKey])
}

func TestHandleScaleDownStartsDrain(t *testing.T) {
	ctx := context.Background()
	timeout := int32(15)
	podSet := &orchestrationv1alpha1.PodSet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-podset", Namespace: "test-namespace"},
		Spec: orchestrationv1alpha1.PodSetSpec{
			PodGroupSize: 1,
			Drain:        &orchestrationv1alpha1.RoleDrainSpec{TimeoutSeconds: &timeout},
		},
	}
	activePods := []corev1.Pod{
		podSetScaleDownPod("test-podset-0", 0),
		podSetScaleDownPod("test-podset-1", 1),
	}
	scheme := runtime.NewScheme()
	assert.NoError(t, corev1.AddToScheme(scheme))
	assert.NoError(t, orchestrationv1alpha1.AddToScheme(scheme))
	reconciler := &PodSetReconciler{
		Client:        clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(&activePods[0], &activePods[1]).Build(),
		Scheme:        scheme,
		EventRecorder: record.NewFakeRecorder(2),
		DynamicClient: dynamicFake.NewSimpleDynamicClient(scheme),
	}

	result, err := reconciler.handleScaleDown(ctx, podSet, activePods, 2, 1)

	assert.NoError(t, err)
	assert.True(t, result.Changed)
	assert.Equal(t, 15*time.Second, result.RequeueAfter)
	updated := &corev1.Pod{}
	assert.NoError(t, reconciler.Get(ctx, client.ObjectKey{Namespace: "test-namespace", Name: "test-podset-1"}, updated))
	assert.Equal(t, "true", updated.Annotations[aibrixconst.PodDrainingAnnotationKey])
	assert.Equal(t, aibrixconst.PodDrainReasonScaleIn, updated.Annotations[aibrixconst.PodDrainReasonAnnotationKey])
	assert.Equal(t, aibrixconst.PodDrainTargetActionDelete, updated.Annotations[aibrixconst.PodDrainTargetActionAnnotationKey])
}

func TestReconcilePodsScaleDownCancelClearsDrain(t *testing.T) {
	ctx := context.Background()
	timeout := int32(15)
	podSet := &orchestrationv1alpha1.PodSet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-podset", Namespace: "test-namespace"},
		Spec: orchestrationv1alpha1.PodSetSpec{
			PodGroupSize: 1,
			Drain:        &orchestrationv1alpha1.RoleDrainSpec{TimeoutSeconds: &timeout},
		},
	}
	pod0 := podSetScaleDownPod("test-podset-0", 0)
	pod1 := podSetScaleDownPod("test-podset-1", 1)
	scheme := runtime.NewScheme()
	assert.NoError(t, corev1.AddToScheme(scheme))
	assert.NoError(t, orchestrationv1alpha1.AddToScheme(scheme))
	reconciler := &PodSetReconciler{
		Client:        clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(&pod0, &pod1).Build(),
		Scheme:        scheme,
		EventRecorder: record.NewFakeRecorder(10),
		DynamicClient: dynamicFake.NewSimpleDynamicClient(scheme),
	}

	result, err := reconciler.reconcilePods(ctx, podSet)
	assert.NoError(t, err)
	require.True(t, result.Changed)
	require.Equal(t, 15*time.Second, result.RequeueAfter)

	podSet.Spec.PodGroupSize = 2
	result, err = reconciler.reconcilePods(ctx, podSet)

	assert.NoError(t, err)
	assert.True(t, result.Changed)
	assert.Zero(t, result.RequeueAfter)
	pods := &corev1.PodList{}
	assert.NoError(t, reconciler.List(ctx, pods))
	assert.Len(t, pods.Items, 2)
	for i := range pods.Items {
		assert.NotEqual(t, "true", pods.Items[i].Annotations[aibrixconst.PodDrainingAnnotationKey])
		assert.Empty(t, pods.Items[i].Annotations[aibrixconst.PodDrainStartTimeAnnotationKey])
		assert.Empty(t, pods.Items[i].Annotations[aibrixconst.PodDrainReasonAnnotationKey])
		assert.Empty(t, pods.Items[i].Annotations[aibrixconst.PodDrainTargetActionAnnotationKey])
	}
}

func TestHandleScaleDownCancelsStaleDrainOutsideDeleteSet(t *testing.T) {
	ctx := context.Background()
	timeout := int32(15)
	podSet := &orchestrationv1alpha1.PodSet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-podset", Namespace: "test-namespace"},
		Spec: orchestrationv1alpha1.PodSetSpec{
			PodGroupSize: 1,
			Drain:        &orchestrationv1alpha1.RoleDrainSpec{TimeoutSeconds: &timeout},
		},
	}
	pod0 := podSetScaleDownPod("test-podset-0", 0)
	pod0.Annotations = scaleInDrainAnnotations(time.Now().Add(-5 * time.Second))
	pod1 := podSetScaleDownPod("test-podset-1", 1)
	pod2 := podSetScaleDownPod("test-podset-2", 2)
	activePods := []corev1.Pod{pod0, pod1, pod2}
	scheme := runtime.NewScheme()
	assert.NoError(t, corev1.AddToScheme(scheme))
	assert.NoError(t, orchestrationv1alpha1.AddToScheme(scheme))
	reconciler := &PodSetReconciler{
		Client:        clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(&pod0, &pod1, &pod2).Build(),
		Scheme:        scheme,
		EventRecorder: record.NewFakeRecorder(10),
		DynamicClient: dynamicFake.NewSimpleDynamicClient(scheme),
	}

	result, err := reconciler.handleScaleDown(ctx, podSet, activePods, 3, 1)

	assert.NoError(t, err)
	assert.True(t, result.Changed)
	assert.Equal(t, 15*time.Second, result.RequeueAfter)
	updated0 := &corev1.Pod{}
	assert.NoError(t, reconciler.Get(ctx, client.ObjectKey{Namespace: "test-namespace", Name: "test-podset-0"}, updated0))
	assert.Empty(t, updated0.Annotations[aibrixconst.PodDrainingAnnotationKey])
	updated1 := &corev1.Pod{}
	assert.NoError(t, reconciler.Get(ctx, client.ObjectKey{Namespace: "test-namespace", Name: "test-podset-1"}, updated1))
	assert.Equal(t, "true", updated1.Annotations[aibrixconst.PodDrainingAnnotationKey])
	updated2 := &corev1.Pod{}
	assert.NoError(t, reconciler.Get(ctx, client.ObjectKey{Namespace: "test-namespace", Name: "test-podset-2"}, updated2))
	assert.Equal(t, "true", updated2.Annotations[aibrixconst.PodDrainingAnnotationKey])
}

func TestHandleScaleDownKeepsDeleteSetDrainAndDeletesWhenExpired(t *testing.T) {
	ctx := context.Background()
	timeout := int32(15)
	podSet := &orchestrationv1alpha1.PodSet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-podset", Namespace: "test-namespace"},
		Spec: orchestrationv1alpha1.PodSetSpec{
			PodGroupSize: 1,
			Drain:        &orchestrationv1alpha1.RoleDrainSpec{TimeoutSeconds: &timeout},
		},
	}
	pod0 := podSetScaleDownPod("test-podset-0", 0)
	pod1 := podSetScaleDownPod("test-podset-1", 1)
	pod1.Annotations = scaleInDrainAnnotations(time.Now().Add(-30 * time.Second))
	activePods := []corev1.Pod{pod0, pod1}
	scheme := runtime.NewScheme()
	assert.NoError(t, corev1.AddToScheme(scheme))
	assert.NoError(t, orchestrationv1alpha1.AddToScheme(scheme))
	reconciler := &PodSetReconciler{
		Client:        clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(&pod0, &pod1).Build(),
		Scheme:        scheme,
		EventRecorder: record.NewFakeRecorder(10),
		DynamicClient: dynamicFake.NewSimpleDynamicClient(scheme),
	}

	result, err := reconciler.handleScaleDown(ctx, podSet, activePods, 2, 1)

	assert.NoError(t, err)
	assert.True(t, result.Changed)
	assert.Zero(t, result.RequeueAfter)
	deleted := &corev1.Pod{}
	err = reconciler.Get(ctx, client.ObjectKey{Namespace: "test-namespace", Name: "test-podset-1"}, deleted)
	assert.True(t, apierrors.IsNotFound(err))
	kept := &corev1.Pod{}
	assert.NoError(t, reconciler.Get(ctx, client.ObjectKey{Namespace: "test-namespace", Name: "test-podset-0"}, kept))
}

func TestReconcilePodsDoesNotCancelRolloutDrain(t *testing.T) {
	ctx := context.Background()
	timeout := int32(15)
	podSet := &orchestrationv1alpha1.PodSet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-podset", Namespace: "test-namespace"},
		Spec: orchestrationv1alpha1.PodSetSpec{
			PodGroupSize: 1,
			Drain:        &orchestrationv1alpha1.RoleDrainSpec{TimeoutSeconds: &timeout},
		},
	}
	pod0 := podSetScaleDownPod("test-podset-0", 0)
	pod0.Annotations = scaleInDrainAnnotations(time.Now().Add(-5 * time.Second))
	pod0.Annotations[aibrixconst.PodDrainReasonAnnotationKey] = aibrixconst.PodDrainReasonRollout
	scheme := runtime.NewScheme()
	assert.NoError(t, corev1.AddToScheme(scheme))
	assert.NoError(t, orchestrationv1alpha1.AddToScheme(scheme))
	reconciler := &PodSetReconciler{
		Client:        clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(&pod0).Build(),
		Scheme:        scheme,
		EventRecorder: record.NewFakeRecorder(10),
		DynamicClient: dynamicFake.NewSimpleDynamicClient(scheme),
	}

	result, err := reconciler.reconcilePods(ctx, podSet)

	assert.NoError(t, err)
	assert.False(t, result.Changed)
	assert.Zero(t, result.RequeueAfter)
	updated := &corev1.Pod{}
	assert.NoError(t, reconciler.Get(ctx, client.ObjectKey{Namespace: "test-namespace", Name: "test-podset-0"}, updated))
	assert.Equal(t, "true", updated.Annotations[aibrixconst.PodDrainingAnnotationKey])
	assert.Equal(t, aibrixconst.PodDrainReasonRollout, updated.Annotations[aibrixconst.PodDrainReasonAnnotationKey])
}

func TestHandleReplaceUnhealthyDeletesImmediatelyWithoutDrain(t *testing.T) {
	ctx := context.Background()
	timeout := int32(15)
	podSet := &orchestrationv1alpha1.PodSet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-podset", Namespace: "test-namespace"},
		Spec: orchestrationv1alpha1.PodSetSpec{
			PodGroupSize:   2,
			RecoveryPolicy: orchestrationv1alpha1.ReplaceUnhealthy,
			Drain:          &orchestrationv1alpha1.RoleDrainSpec{TimeoutSeconds: &timeout},
		},
	}
	unhealthyPod := podSetScaleDownPod("test-podset-0", 0)
	unhealthyPod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "runtime", RestartCount: 1}}
	healthyPod := podSetScaleDownPod("test-podset-1", 1)
	scheme := runtime.NewScheme()
	assert.NoError(t, corev1.AddToScheme(scheme))
	assert.NoError(t, orchestrationv1alpha1.AddToScheme(scheme))
	reconciler := &PodSetReconciler{
		Client:        clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(&unhealthyPod, &healthyPod).Build(),
		Scheme:        scheme,
		EventRecorder: record.NewFakeRecorder(2),
		DynamicClient: dynamicFake.NewSimpleDynamicClient(scheme),
	}

	result, err := reconciler.handleReplaceUnhealthy(ctx, podSet, []corev1.Pod{unhealthyPod, healthyPod}, 2, 2)

	assert.NoError(t, err)
	assert.True(t, result.Changed)
	assert.Zero(t, result.RequeueAfter)
	updated := &corev1.Pod{}
	err = reconciler.Get(ctx, client.ObjectKey{Namespace: "test-namespace", Name: "test-podset-0"}, updated)
	assert.True(t, apierrors.IsNotFound(err))
}

func TestReconcilePodsReplacesTerminatedPod(t *testing.T) {
	for _, phase := range []corev1.PodPhase{corev1.PodFailed, corev1.PodSucceeded} {
		t.Run(string(phase), func(t *testing.T) {
			ctx := context.Background()
			podSet := &orchestrationv1alpha1.PodSet{
				ObjectMeta: metav1.ObjectMeta{Name: "test-podset", Namespace: "test-namespace"},
				Spec: orchestrationv1alpha1.PodSetSpec{
					PodGroupSize:   3,
					RecoveryPolicy: orchestrationv1alpha1.ReplaceUnhealthy,
				},
			}
			healthyPod := podSetScaleDownPod("test-podset-0", 0)
			firstTerminatedPod := podSetScaleDownPod("test-podset-1", 1)
			firstTerminatedPod.Status.Phase = phase
			secondTerminatedPod := podSetScaleDownPod("test-podset-2", 2)
			secondTerminatedPod.Status.Phase = phase
			scheme := runtime.NewScheme()
			assert.NoError(t, corev1.AddToScheme(scheme))
			assert.NoError(t, orchestrationv1alpha1.AddToScheme(scheme))
			recorder := record.NewFakeRecorder(10)
			reconciler := &PodSetReconciler{
				Client:        clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(&healthyPod, &firstTerminatedPod, &secondTerminatedPod).Build(),
				Scheme:        scheme,
				EventRecorder: recorder,
				DynamicClient: dynamicFake.NewSimpleDynamicClient(scheme),
			}
			keys := []client.ObjectKey{
				{Namespace: "test-namespace", Name: "test-podset-1"},
				{Namespace: "test-namespace", Name: "test-podset-2"},
			}

			// The first pass only deletes the terminated pods and records an event for each of them.
			_, err := reconciler.reconcilePods(ctx, podSet)
			assert.NoError(t, err)
			for _, key := range keys {
				assert.True(t, apierrors.IsNotFound(reconciler.Get(ctx, key, &corev1.Pod{})))
			}
			require.Len(t, recorder.Events, 2)
			assert.ElementsMatch(t, []string{
				"Normal DeletingTerminatedPod Deleting pod test-podset-1 in phase " + string(phase) + " so it can be replaced.",
				"Normal DeletingTerminatedPod Deleting pod test-podset-2 in phase " + string(phase) + " so it can be replaced.",
			}, []string{<-recorder.Events, <-recorder.Events})

			// The second pass creates their replacements.
			_, err = reconciler.reconcilePods(ctx, podSet)
			assert.NoError(t, err)
			for _, key := range keys {
				replaced := &corev1.Pod{}
				assert.NoError(t, reconciler.Get(ctx, key, replaced))
				assert.NotEqual(t, phase, replaced.Status.Phase)
			}
		})
	}
}

func TestReconcilePodsCreatesMissingPodsPastTerminatingPod(t *testing.T) {
	ctx := context.Background()
	podSet := &orchestrationv1alpha1.PodSet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-podset", Namespace: "test-namespace"},
		Spec: orchestrationv1alpha1.PodSetSpec{
			PodGroupSize:   3,
			RecoveryPolicy: orchestrationv1alpha1.ReplaceUnhealthy,
		},
	}
	healthyPod := podSetScaleDownPod("test-podset-0", 0)
	// A finalizer holds the failed pod while it is being deleted.
	terminatingPod := podSetScaleDownPod("test-podset-1", 1)
	terminatingPod.Status.Phase = corev1.PodFailed
	now := metav1.Now()
	terminatingPod.DeletionTimestamp = &now
	terminatingPod.Finalizers = []string{"example.com/hold"}
	scheme := runtime.NewScheme()
	assert.NoError(t, corev1.AddToScheme(scheme))
	assert.NoError(t, orchestrationv1alpha1.AddToScheme(scheme))
	reconciler := &PodSetReconciler{
		Client:        clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(&healthyPod, &terminatingPod).Build(),
		Scheme:        scheme,
		EventRecorder: record.NewFakeRecorder(10),
		DynamicClient: dynamicFake.NewSimpleDynamicClient(scheme),
	}

	_, err := reconciler.reconcilePods(ctx, podSet)
	assert.NoError(t, err)

	assert.NoError(t, reconciler.Get(ctx, client.ObjectKey{Namespace: "test-namespace", Name: "test-podset-2"}, &corev1.Pod{}))
}

func TestReconcileRestoresMissingPodIndex(t *testing.T) {
	timeout := int32(600)
	withIndex := func(name, index string) corev1.Pod {
		pod := podSetScaleDownPod(name, 0)
		pod.Labels[constants.PodGroupIndexLabelKey] = index
		return pod
	}
	withoutIndex := func(name string) corev1.Pod {
		pod := podSetScaleDownPod(name, 0)
		delete(pod.Labels, constants.PodGroupIndexLabelKey)
		return pod
	}
	terminating := func(index int, phase corev1.PodPhase) corev1.Pod {
		pod := podSetScaleDownPod("test-podset-"+strconv.Itoa(index), index)
		now := metav1.Now()
		pod.DeletionTimestamp = &now
		pod.Finalizers = []string{"example.com/hold"}
		pod.Status.Phase = phase
		return pod
	}
	pod := func(index int) corev1.Pod {
		return podSetScaleDownPod("test-podset-"+strconv.Itoa(index), index)
	}
	draining := pod(2)
	draining.Annotations = scaleInDrainAnnotations(time.Now().Add(-5 * time.Second))
	restarted := pod(1)
	restarted.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", RestartCount: 1}}

	tests := []struct {
		name   string
		policy orchestrationv1alpha1.PodRecoveryPolicy
		drain  *orchestrationv1alpha1.RoleDrainSpec
		pods   []corev1.Pod
		want   []string
		kept   []string // existing pods that must survive as the same object
	}{
		{
			name:   "scaled down while index 0 is missing",
			policy: orchestrationv1alpha1.ReplaceUnhealthy,
			pods:   []corev1.Pod{pod(1), pod(2)},
			want:   []string{"test-podset-0", "test-podset-1"},
			kept:   []string{"test-podset-1"},
		},
		{
			name:   "scaled down by more than one while index 0 is missing",
			policy: orchestrationv1alpha1.ReplaceUnhealthy,
			pods:   []corev1.Pod{pod(1), pod(2), pod(3)},
			want:   []string{"test-podset-0", "test-podset-1"},
			kept:   []string{"test-podset-1"},
		},
		{
			name:   "index 0 is lost while the extra pod drains",
			policy: orchestrationv1alpha1.ReplaceUnhealthy,
			drain:  &orchestrationv1alpha1.RoleDrainSpec{TimeoutSeconds: &timeout},
			pods:   []corev1.Pod{pod(1), draining},
			want:   []string{"test-podset-0", "test-podset-1", "test-podset-2"},
			kept:   []string{"test-podset-1", "test-podset-2"},
		},
		{
			name:   "a restarted pod is not replaced along with the missing one",
			policy: orchestrationv1alpha1.ReplaceUnhealthy,
			pods:   []corev1.Pod{restarted, pod(2)},
			want:   []string{"test-podset-0", "test-podset-1"},
			kept:   []string{"test-podset-1"},
		},
		{
			name:   "recreate policy replaces the whole group",
			policy: orchestrationv1alpha1.RecreatePodRecreateStrategy,
			pods:   []corev1.Pod{pod(1), pod(2)},
			want:   []string{"test-podset-0", "test-podset-1"},
		},
		{
			name:   "duplicate index fills the count",
			policy: orchestrationv1alpha1.ReplaceUnhealthy,
			pods:   []corev1.Pod{pod(0), withIndex("test-podset-copy", "0")},
			want:   []string{"test-podset-0", "test-podset-1"},
			kept:   []string{"test-podset-0"},
		},
		{
			name:   "negative index fills the count",
			policy: orchestrationv1alpha1.ReplaceUnhealthy,
			pods:   []corev1.Pod{withIndex("test-podset-negative", "-1"), pod(0)},
			want:   []string{"test-podset-0", "test-podset-1"},
			kept:   []string{"test-podset-0"},
		},
		{
			name:   "pod without an index label fills the count",
			policy: orchestrationv1alpha1.ReplaceUnhealthy,
			pods:   []corev1.Pod{pod(0), withoutIndex("test-podset-extra")},
			want:   []string{"test-podset-0", "test-podset-1"},
			kept:   []string{"test-podset-0"},
		},
		{
			name:   "pod without an index label holds the name of the missing pod",
			policy: orchestrationv1alpha1.ReplaceUnhealthy,
			pods:   []corev1.Pod{pod(0), withoutIndex("test-podset-1")},
			want:   []string{"test-podset-0", "test-podset-1"},
			kept:   []string{"test-podset-0", "test-podset-1"},
		},
		{
			name:   "surplus pods are removed when a pod without an index label holds the missing name",
			policy: orchestrationv1alpha1.ReplaceUnhealthy,
			pods:   []corev1.Pod{pod(0), withoutIndex("test-podset-1"), pod(2)},
			want:   []string{"test-podset-0", "test-podset-1"},
			kept:   []string{"test-podset-0"},
		},
		{
			name:   "running pod being deleted keeps its index until it is gone",
			policy: orchestrationv1alpha1.ReplaceUnhealthy,
			pods:   []corev1.Pod{terminating(0, corev1.PodRunning), pod(1)},
			want:   []string{"test-podset-0", "test-podset-1"},
			kept:   []string{"test-podset-0", "test-podset-1"},
		},
		{
			name:   "failed pod being deleted keeps its index until it is gone",
			policy: orchestrationv1alpha1.RecreatePodRecreateStrategy,
			pods:   []corev1.Pod{terminating(0, corev1.PodFailed), pod(1), pod(2)},
			want:   []string{"test-podset-0", "test-podset-1", "test-podset-2"},
			kept:   []string{"test-podset-0", "test-podset-1", "test-podset-2"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			podSet := &orchestrationv1alpha1.PodSet{
				ObjectMeta: metav1.ObjectMeta{Name: "test-podset", Namespace: "test-namespace", Finalizers: []string{PodSetFinalizer}},
				Spec:       orchestrationv1alpha1.PodSetSpec{PodGroupSize: 2, RecoveryPolicy: tt.policy, Drain: tt.drain},
			}
			scheme := runtime.NewScheme()
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, orchestrationv1alpha1.AddToScheme(scheme))
			builder := clientFake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(podSet).WithObjects(podSet)
			for i := range tt.pods {
				existing := tt.pods[i].DeepCopy()
				existing.UID = types.UID("original-" + existing.Name)
				builder = builder.WithObjects(existing)
			}
			cli := builder.Build()
			reconciler := &PodSetReconciler{
				Client:        cli,
				Scheme:        scheme,
				EventRecorder: record.NewFakeRecorder(100),
				DynamicClient: dynamicFake.NewSimpleDynamicClient(scheme),
			}
			reconcile := func() map[string]corev1.Pod {
				t.Helper()
				_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(podSet)})
				require.NoError(t, err)
				pods := &corev1.PodList{}
				require.NoError(t, cli.List(ctx, pods))
				byName := make(map[string]corev1.Pod, len(pods.Items))
				for _, p := range pods.Items {
					byName[p.Name] = p
				}
				return byName
			}

			for i := 0; i < 5; i++ {
				reconcile()
			}
			settled := reconcile()
			names := make([]string, 0, len(settled))
			for name := range settled {
				names = append(names, name)
			}
			assert.ElementsMatch(t, tt.want, names)
			for _, name := range tt.want {
				original := types.UID("original-" + name)
				if slices.Contains(tt.kept, name) {
					assert.Equal(t, original, settled[name].UID, "pod %s was replaced", name)
				} else {
					assert.NotEqual(t, original, settled[name].UID, "pod %s was not replaced", name)
				}
			}
			if tt.drain != nil {
				assert.Equal(t, draining.Annotations, settled[draining.Name].Annotations, "the extra pod keeps its drain start time")
			}
			assert.Equal(t, settled, reconcile(), "another reconcile must not change the pods")
		})
	}
}

func TestReconcileScalesDownWhenMissingPodCannotBeCreated(t *testing.T) {
	ctx := context.Background()
	podSet := &orchestrationv1alpha1.PodSet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-podset", Namespace: "test-namespace", Finalizers: []string{PodSetFinalizer}},
		Spec:       orchestrationv1alpha1.PodSetSpec{PodGroupSize: 2, RecoveryPolicy: orchestrationv1alpha1.ReplaceUnhealthy},
	}
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, orchestrationv1alpha1.AddToScheme(scheme))
	builder := clientFake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(podSet).WithObjects(podSet)
	for i := 1; i <= 3; i++ {
		pod := podSetScaleDownPod("test-podset-"+strconv.Itoa(i), i)
		builder = builder.WithObjects(&pod)
	}
	quotaErr := apierrors.NewForbidden(corev1.Resource("pods"), "test-podset-0", errors.New("exceeded quota"))
	cli := builder.WithInterceptorFuncs(interceptor.Funcs{
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			return quotaErr
		},
	}).Build()
	reconciler := &PodSetReconciler{
		Client:        cli,
		Scheme:        scheme,
		EventRecorder: record.NewFakeRecorder(100),
		DynamicClient: dynamicFake.NewSimpleDynamicClient(scheme),
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(podSet)})
	assert.ErrorIs(t, err, quotaErr)

	pods := &corev1.PodList{}
	require.NoError(t, cli.List(ctx, pods))
	names := make([]string, 0, len(pods.Items))
	for _, pod := range pods.Items {
		names = append(names, pod.Name)
	}
	assert.ElementsMatch(t, []string{"test-podset-1", "test-podset-2"}, names)
}

func podSetScaleDownPod(name string, index int) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "test-namespace",
			Labels: map[string]string{
				constants.PodSetNameLabelKey:    "test-podset",
				constants.PodGroupIndexLabelKey: strconv.Itoa(index),
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

func scaleInDrainAnnotations(start time.Time) map[string]string {
	return map[string]string{
		aibrixconst.PodDrainingAnnotationKey:          "true",
		aibrixconst.PodDrainStartTimeAnnotationKey:    start.UTC().Format(time.RFC3339),
		aibrixconst.PodDrainReasonAnnotationKey:       aibrixconst.PodDrainReasonScaleIn,
		aibrixconst.PodDrainTargetActionAnnotationKey: aibrixconst.PodDrainTargetActionDelete,
	}
}
