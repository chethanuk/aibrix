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

package modelrouter

import (
	"context"
	"errors"
	"fmt"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	modelv1alpha1 "github.com/vllm-project/aibrix/api/model/v1alpha1"
	orchestrationv1alpha1 "github.com/vllm-project/aibrix/api/orchestration/v1alpha1"
	"github.com/vllm-project/aibrix/pkg/constants"
)

const createdUIDKey = "httproute.aibrix.ai/created-uid"

func renameTestDeployment(namespace, name string, labels map[string]string) *appsv1.Deployment {
	return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: labels}}
}

// A workload that stops serving a model must not leave that model's route
// behind, and must not take the route away from a workload that still serves it.
func TestModelNameChangeRemovesOldRoute(t *testing.T) {
	now := metav1.Now()
	oldLabels := modelWorkloadLabels("old-model", "8000")
	newLabels := modelWorkloadLabels("new-model", "8000")

	tests := []struct {
		name           string
		newLabels      map[string]string
		newAnnotations map[string]string
		deleting       bool
		others         []client.Object
		lws            []unstructured.Unstructured
		// lwsNotWatched means that no informer was registered for the kind.
		lwsNotWatched bool
		wantOldRoute  bool
		wantNewRoute  bool
		// wantBackend is the namespace the old route points to after a resync.
		wantBackend string
	}{
		{name: "model renamed", newLabels: newLabels, wantNewRoute: true},
		{name: "model label removed"},
		{
			name:           "model label replaced by an annotation with a new name",
			newAnnotations: map[string]string{constants.ModelLabelName: "new-model"},
			wantNewRoute:   true,
		},
		{name: "model renamed and workload deleted in one update", newLabels: newLabels, deleting: true},
		{
			name:         "same namespace still serves the old model",
			newLabels:    newLabels,
			others:       []client.Object{renameTestDeployment("models", "other", oldLabels)},
			wantOldRoute: true, wantNewRoute: true, wantBackend: "models",
		},
		{
			name:         "deployment in another namespace still serves the old model",
			newLabels:    newLabels,
			others:       []client.Object{renameTestDeployment("team-b", "other", oldLabels)},
			wantOldRoute: true, wantNewRoute: true, wantBackend: "team-b",
		},
		{
			name: "label removed, model adapter in another namespace still serves the old model",
			others: []client.Object{&modelv1alpha1.ModelAdapter{
				ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "team-b", Labels: oldLabels},
			}},
			wantOldRoute: true, wantBackend: "team-b",
		},
		{
			name:      "ray cluster fleet in another namespace still serves the old model",
			newLabels: newLabels,
			others: []client.Object{&orchestrationv1alpha1.RayClusterFleet{
				ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "team-b", Labels: oldLabels},
			}},
			wantOldRoute: true, wantNewRoute: true, wantBackend: "team-b",
		},
		{
			name:         "leader worker set in another namespace still serves the old model",
			newLabels:    newLabels,
			lws:          []unstructured.Unstructured{*labeledLeaderWorkerSet("team-b", "other", "old-model")},
			wantOldRoute: true, wantNewRoute: true, wantBackend: "team-b",
		},
		{
			name:          "leader worker set that has no informer still serves the old model",
			newLabels:     newLabels,
			lws:           []unstructured.Unstructured{*labeledLeaderWorkerSet("team-b", "other", "old-model")},
			lwsNotWatched: true,
			// The resync cannot see it, so the backend never moves.
			wantOldRoute: true, wantNewRoute: true, wantBackend: "models",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oldObj := renameTestDeployment("models", "llama", oldLabels)
			live := renameTestDeployment("models", "llama", tt.newLabels)
			live.Annotations = tt.newAnnotations
			if tt.deleting {
				live.DeletionTimestamp = &now
				// The fake client rejects objects with a deletion timestamp but no finalizer.
				live.Finalizers = []string{"test.aibrix.ai/hold"}
			}
			// The informer updates its cache before it calls the handler.
			objs := append(tt.others, live)
			for i := range tt.lws {
				objs = append(objs, tt.lws[i].DeepCopy())
			}
			m := newEventTestRouter(t, objs...)
			m.Client = &routeFaultClient{Client: m.Client, t: t}
			if !tt.lwsNotWatched {
				m.workloadGVKs = []schema.GroupVersionKind{leaderWorkerSetGVK}
			}
			m.cacheReader = &unstructuredCacheReader{items: tt.lws}
			m.addRouteFromDeployment(oldObj)

			m.updateRouteFromWorkload(oldObj, live.DeepCopy())

			check := func(when string) {
				t.Helper()
				if got := httpRouteExists(t, m.Client, "old-model"); got != tt.wantOldRoute {
					t.Fatalf("route for old-model exists %s = %v, want %v", when, got, tt.wantOldRoute)
				}
				if got := httpRouteExists(t, m.Client, "new-model"); got != tt.wantNewRoute {
					t.Fatalf("route for new-model exists %s = %v, want %v", when, got, tt.wantNewRoute)
				}
			}
			check("after the update")
			if err := m.ensureHTTPRoutes(context.Background()); err != nil {
				t.Fatal(err)
			}
			check("after a resync")
			if tt.wantOldRoute {
				backend := getHTTPRoute(t, m.Client, "old-model").Spec.Rules[0].BackendRefs[0]
				if got := string(*backend.Namespace); got != tt.wantBackend {
					t.Errorf("old-model backend namespace after a resync = %q, want %q", got, tt.wantBackend)
				}
			}
		})
	}
}

// The cleanup may delete only a route that the controller created, and only the
// exact object that it read.
func TestModelNameChangeKeepsRoute(t *testing.T) {
	errUnavailable := errors.New("api unavailable")
	routes := schema.GroupResource{Group: gatewayv1.GroupName, Resource: "httproutes"}
	handMade := func(annotations map[string]string) *gatewayv1.HTTPRoute {
		return &gatewayv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{
			Name: "old-model-router", Namespace: aibrixEnvoyGatewayNamespace, UID: "hand-made", Annotations: annotations,
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubectl"}},
		}}
	}
	edit := func(change func(*gatewayv1.HTTPRoute)) func(*testing.T, client.Client) {
		return func(t *testing.T, c client.Client) {
			route := getHTTPRoute(t, c, "old-model")
			change(route)
			if err := c.Update(context.Background(), route); err != nil {
				t.Fatal(err)
			}
		}
	}
	recreate := func(change func(*gatewayv1.HTTPRoute)) func(*testing.T, client.Client) {
		return func(t *testing.T, c client.Client) {
			route := getHTTPRoute(t, c, "old-model")
			if err := c.Delete(context.Background(), route); err != nil {
				t.Fatal(err)
			}
			route.UID, route.ResourceVersion = "", ""
			change(route)
			if err := c.Create(context.Background(), route); err != nil {
				t.Fatal(err)
			}
		}
	}
	keepMark := func(*gatewayv1.HTTPRoute) {}
	dropMark := func(route *gatewayv1.HTTPRoute) { route.Annotations = nil }
	applyManifest := edit(func(route *gatewayv1.HTTPRoute) {
		route.Spec.Rules[0].BackendRefs[0].Name = "user-service"
		route.ManagedFields = append(route.ManagedFields, metav1.ManagedFieldsEntry{Manager: "kubectl"})
	})

	tests := []struct {
		name string
		// existing is there before the workload; otherwise the controller creates the route.
		existing *gatewayv1.HTTPRoute
		// userChange happens after the controller has handled the workload.
		userChange func(*testing.T, client.Client)
		resync     bool
		faults     routeFaults
	}{
		{name: "hand-made route", existing: handMade(nil)},
		{name: "hand-made route after a resync", existing: handMade(nil), resync: true},
		{name: "hand-made route marked for another route", existing: handMade(map[string]string{createdUIDKey: "other"})},
		{name: "controller-made route from before the upgrade", userChange: edit(dropMark)},
		{name: "controller-made route deleted and applied again with its mark", userChange: recreate(keepMark)},
		{name: "user manifest applied over the controller-made route", userChange: applyManifest},
		{name: "user manifest applied over the controller-made route, then a resync", userChange: applyManifest, resync: true},
		{name: "mark could not be written", faults: routeFaults{patchErr: errUnavailable}},
		{name: "read misses the route", faults: routeFaults{getErr: apierrors.NewNotFound(routes, "old-model-router")}},
		{name: "read fails", faults: routeFaults{getErr: errUnavailable}},
		{name: "route recreated by hand between read and delete", faults: routeFaults{beforeDelete: recreate(dropMark)}},
		{name: "route recreated with its mark between read and delete", faults: routeFaults{beforeDelete: recreate(keepMark)}},
		{name: "route taken over by a user between read and delete", faults: routeFaults{beforeDelete: edit(dropMark)}},
		{name: "delete conflicts", faults: routeFaults{deleteErr: apierrors.NewConflict(routes, "old-model-router", errUnavailable)}},
		{name: "first workload list fails", faults: routeFaults{failList: 1}},
		{name: "second workload list fails", faults: routeFaults{failList: 2}},
	}
	for _, tt := range tests {
		for change, newLabels := range map[string]map[string]string{
			"renamed":       modelWorkloadLabels("new-model", "8000"),
			"label removed": nil,
		} {
			t.Run(tt.name+", model "+change, func(t *testing.T) {
				ctx := context.Background()
				oldObj := renameTestDeployment("models", "llama", modelWorkloadLabels("old-model", "8000"))
				newObj := renameTestDeployment("models", "llama", newLabels)
				objs := []client.Object{oldObj.DeepCopy()}
				if tt.existing != nil {
					objs = append(objs, tt.existing.DeepCopy())
				}
				m := newEventTestRouter(t, objs...)
				live := m.Client
				c := &routeFaultClient{Client: live, t: t, routeFaults: routeFaults{patchErr: tt.faults.patchErr}}
				m.Client = c
				m.addRouteFromDeployment(oldObj)
				if tt.userChange != nil {
					tt.userChange(t, c)
				}
				if tt.resync {
					if err := m.ensureHTTPRoutes(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if err := m.Update(ctx, newObj.DeepCopy()); err != nil {
					t.Fatal(err)
				}
				c.routeFaults, c.lists = tt.faults, 0

				m.updateRouteFromWorkload(oldObj, newObj)

				if !httpRouteExists(t, live, "old-model") {
					t.Error("the route for old-model was deleted")
				}
				if got, want := httpRouteExists(t, live, "new-model"), newLabels != nil; got != want {
					t.Errorf("route for new-model exists = %v, want %v", got, want)
				}
			})
		}
	}
}

// Only a route that the controller itself creates carries its own UID as a mark.
// A route that was there first stays unmarked, also when a resync rewrites its spec.
func TestCreatedRouteCarriesMark(t *testing.T) {
	workload := renameTestDeployment("models", "llama", modelWorkloadLabels("llama-7b", "8000"))
	existing := &gatewayv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{
		Name: "llama-7b-router", Namespace: aibrixEnvoyGatewayNamespace, UID: "hand-made",
	}}

	tests := []struct {
		name string
		objs []client.Object
		add  bool
		want bool
	}{
		{name: "created by the add handler", objs: []client.Object{workload}, add: true, want: true},
		{name: "created by the resync", objs: []client.Object{workload}, want: true},
		{name: "already there", objs: []client.Object{workload, existing}, add: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := newEventTestRouter(t, tt.objs...)
			m.Client = &routeFaultClient{Client: m.Client, t: t}
			checkMark := func(when string) {
				t.Helper()
				route := getHTTPRoute(t, m.Client, "llama-7b")
				mark, marked := route.Annotations[createdUIDKey]
				if marked != tt.want || (tt.want && (mark == "" || mark != string(route.UID))) {
					t.Errorf("mark %s = %q (present %v), route UID %q, want mark %v", when, mark, marked, route.UID, tt.want)
				}
			}
			if tt.add {
				m.addRouteFromDeployment(workload)
				checkMark("after add")
				// Make the spec stale so that the resync rewrites the route.
				route := getHTTPRoute(t, m.Client, "llama-7b")
				route.Spec.Rules = nil
				if err := m.Update(context.Background(), route); err != nil {
					t.Fatal(err)
				}
			}
			if err := m.ensureHTTPRoutes(context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(getHTTPRoute(t, m.Client, "llama-7b").Spec.Rules) == 0 {
				t.Fatal("the resync did not write the route")
			}
			checkMark("after a resync")
		})
	}
}

type routeFaults struct {
	getErr       error
	patchErr     error
	deleteErr    error
	beforeDelete func(*testing.T, client.Client)
	// failList is the number of the List call that fails, counted from 1.
	failList int
}

// routeFaultClient also gives new routes a UID and field managers, and checks the UID precondition,
// as the API server does and the fake client does not.
type routeFaultClient struct {
	client.Client
	routeFaults
	t       *testing.T
	lists   int
	creates int
}

func (c *routeFaultClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if _, ok := obj.(*gatewayv1.HTTPRoute); ok {
		c.creates++
		obj.SetUID(types.UID(fmt.Sprintf("uid-%d", c.creates)))
		obj.SetManagedFields([]metav1.ManagedFieldsEntry{{Manager: "manager"}, {Manager: "envoy-gateway", Subresource: "status"}})
	}
	return c.Client.Create(ctx, obj, opts...)
}

func (c *routeFaultClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*gatewayv1.HTTPRoute); ok && c.getErr != nil {
		return c.getErr
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *routeFaultClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if c.patchErr != nil {
		return c.patchErr
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func (c *routeFaultClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	c.lists++
	if c.lists == c.failList {
		return errors.New("api unavailable")
	}
	return c.Client.List(ctx, list, opts...)
}

func (c *routeFaultClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if c.deleteErr != nil {
		return c.deleteErr
	}
	if hook := c.beforeDelete; hook != nil {
		c.beforeDelete = nil
		hook(c.t, c)
	}
	options := (&client.DeleteOptions{}).ApplyOptions(opts)
	if options.Preconditions != nil && options.Preconditions.UID != nil {
		current := &gatewayv1.HTTPRoute{}
		if err := c.Client.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
			return err
		}
		if current.UID != *options.Preconditions.UID {
			return apierrors.NewConflict(schema.GroupResource{Resource: "httproutes"}, obj.GetName(), errors.New("uid mismatch"))
		}
	}
	return c.Client.Delete(ctx, obj, opts...)
}
