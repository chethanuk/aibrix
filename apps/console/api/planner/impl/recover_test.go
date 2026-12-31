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

package impl

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openai/openai-go/v3"
	"gorm.io/datatypes"
	"k8s.io/utils/ptr"

	"github.com/vllm-project/aibrix/apps/console/api/common"
	plannerapi "github.com/vllm-project/aibrix/apps/console/api/planner/api"
	plannerclient "github.com/vllm-project/aibrix/apps/console/api/planner/client"
	rmtypes "github.com/vllm-project/aibrix/apps/console/api/resource_manager/types"
	"github.com/vllm-project/aibrix/apps/console/api/store"
	"github.com/vllm-project/aibrix/apps/console/api/store/models"
)

func templateReq(jobID string) *plannerapi.EnqueueRequest {
	req := validReq(jobID)
	req.Model = "model-a"
	req.RequestCountTotal = 7
	req.BatchParams.OutputExpiresAfter.Seconds = 7200
	req.BatchParams.Metadata = map[string]string{common.MetadataConsoleCreatedBy: "owner"}
	req.ModelTemplate = &plannerapi.ModelTemplateRef{
		Name:    "tpl",
		Version: "v1",
		Spec:    json.RawMessage(`{"accelerator":{"type":"H100","count":2},"engine":{"image":"vllm/vllm-openai:v1"}}`),
	}
	req.ResourceRequest = &plannerapi.ResourceRequest{
		Replicas:       3,
		ProviderConfig: map[string]any{"duration": "3h"},
	}
	req.Client = &plannerapi.ClientConfig{
		MaxConcurrency: ptr.To[int32](8),
		RetryPolicy:    &plannerapi.ClientRetryPolicy{MaxRetries: ptr.To[int32](5)},
	}
	return req
}

// openStore uses a file: closing a Console can cancel a write, which drops the
// connection and with it a ":memory:" database.
func openStore(t *testing.T) store.Store {
	t.Helper()
	dsn := "file:" + filepath.Join(t.TempDir(), "console.db") + "?_pragma=synchronous(0)"
	db, err := store.NewSQLiteStore(dsn, strings.Repeat("0", 64), nil)
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func startConsole(t *testing.T, db store.Store, prov *fakeProvisioner, bc *fakeBatchClient) *Planner {
	t.Helper()
	q := NewPlanner(PlannerConfig{
		BatchClient:            bc,
		Provisioner:            prov,
		Store:                  db,
		PolicyType:             PlanningPolicyTypeSimple,
		WorkerCount:            1,
		PlanningInterval:       20 * time.Millisecond,
		MaxConcurrentProvision: 1,
	})
	t.Cleanup(func() { _ = q.Close() })
	if err := q.Recover(context.Background()); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	return q
}

func storedJob(t *testing.T, db store.Store, jobID string) *models.Job {
	t.Helper()
	rec, err := db.GetJob(context.Background(), jobID)
	if err != nil || rec == nil {
		t.Fatalf("GetJob(%q) = %v, %v", jobID, rec, err)
	}
	return rec
}

func asJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Errorf("marshal: %v", err)
	}
	return string(b)
}

// One provisioning slot is shared by two jobs, so "waiting" holds a provision
// that is not ready and "queued" has none. A restart at that point must not
// change what is provisioned or submitted.
func TestWaitingJobsRunUnchangedAfterConsoleRestart(t *testing.T) {
	type outcome struct {
		Provisioned map[string][]string
		Submitted   map[string][]string
		Counts      map[string]string
	}
	run := func(t *testing.T, restart bool) outcome {
		db := openStore(t)

		var mu sync.Mutex
		var ready atomic.Bool
		got := outcome{Provisioned: map[string][]string{}, Submitted: map[string][]string{}, Counts: map[string]string{}}
		newProvisioner := func() *fakeProvisioner {
			return &fakeProvisioner{
				ProvisionFn: func(_ context.Context, r *rmtypes.ResourceProvision) (*rmtypes.ProvisionResult, error) {
					mu.Lock()
					defer mu.Unlock()
					got.Provisioned[r.IdempotencyKey] = append(got.Provisioned[r.IdempotencyKey], asJSON(t, r.Spec))
					return &rmtypes.ProvisionResult{
						ProvisionID:    "prov-" + r.IdempotencyKey,
						IdempotencyKey: r.IdempotencyKey,
						Status:         rmtypes.ProvisionStatusProvisioning,
					}, nil
				},
				ListFn: func(_ context.Context, o *rmtypes.ListOptions) ([]*rmtypes.ProvisionResult, error) {
					status := rmtypes.ProvisionStatusProvisioning
					if ready.Load() {
						status = rmtypes.ProvisionStatusRunning
					}
					var out []*rmtypes.ProvisionResult
					for _, id := range *o.ProvisionIDs {
						out = append(out, &rmtypes.ProvisionResult{ProvisionID: id, Status: status})
					}
					return out, nil
				},
			}
		}
		bc := &fakeBatchClient{CreateFn: func(_ context.Context, p openai.BatchNewParams, x plannerclient.AIBrixExtraBody) (*openai.Batch, error) {
			mu.Lock()
			defer mu.Unlock()
			got.Submitted[x.JobID] = append(got.Submitted[x.JobID], asJSON(t, p)+asJSON(t, x))
			return &openai.Batch{ID: "batch-" + x.JobID, Status: openai.BatchStatusInProgress}, nil
		}}

		prov := newProvisioner()
		q := startConsole(t, db, prov, bc)
		for _, id := range []string{"waiting", "queued"} {
			if _, err := q.Enqueue(context.Background(), templateReq(id)); err != nil {
				t.Fatalf("Enqueue(%q): %v", id, err)
			}
			if id == "waiting" {
				waitFor(t, defaultTimeout, func() bool {
					return storedJob(t, db, id).Status == string(plannerapi.JobStatusResourcePreparing)
				}, "job never waited for its resource")
			}
		}
		if s := storedJob(t, db, "queued").Status; s != string(plannerapi.JobStatusQueued) {
			t.Fatalf("setup: second job is %q, want queued", s)
		}
		if restart {
			_ = q.Close()
			prov = newProvisioner()
			startConsole(t, db, prov, bc)
		}
		ready.Store(true)

		for _, id := range []string{"waiting", "queued"} {
			waitFor(t, defaultTimeout, func() bool { return storedJob(t, db, id).BatchID != "" }, "job "+id+" was never submitted")
			got.Counts[id] = string(storedJob(t, db, id).RequestCounts)
			if md := string(storedJob(t, db, id).Metadata); strings.Contains(md, common.MetadataConsoleStoredRequest) {
				t.Errorf("job %q still stores its request after submission: %s", id, md)
			}
		}
		prov.mu.Lock()
		defer prov.mu.Unlock()
		if len(prov.releaseCalls) != 0 {
			t.Errorf("released %v, want nothing released", prov.releaseCalls)
		}
		mu.Lock()
		defer mu.Unlock()
		return got
	}

	want := run(t, false)
	for id, specs := range want.Provisioned {
		if len(specs) != 1 || !strings.Contains(specs[0], "H100") {
			t.Fatalf("setup: job %q provisioned with %v", id, specs)
		}
	}
	for id, sent := range want.Submitted {
		if len(sent) != 1 || !strings.Contains(sent[0], "vllm/vllm-openai:v1") || strings.Contains(sent[0], common.MetadataConsoleStoredRequest) {
			t.Fatalf("job %q submitted as %v", id, sent)
		}
	}
	if !strings.Contains(want.Counts["queued"], "7") {
		t.Fatalf("setup: request counts %v, want the total from the request", want.Counts)
	}
	if got := run(t, true); !reflect.DeepEqual(got, want) {
		t.Errorf("after a restart:\n got %+v\nwant %+v", got, want)
	}
}

func TestRecoverStoredJob(t *testing.T) {
	withMetadata := func(value string) func(*models.Job) {
		return func(rec *models.Job) {
			var md map[string]string
			_ = json.Unmarshal(rec.Metadata, &md)
			delete(md, common.MetadataConsoleStoredRequest)
			if value != "" {
				md[common.MetadataConsoleStoredRequest] = value
			}
			b, _ := json.Marshal(md)
			rec.Metadata = datatypes.JSON(b)
		}
	}
	waiting := &queuedJob{status: plannerapi.JobStatusResourcePreparing, provisionID: "prov-j"}
	queued := &queuedJob{status: plannerapi.JobStatusQueued}
	noTemplate := templateReq("j")
	noTemplate.ModelTemplate = nil
	badTemplate := templateReq("j")
	badTemplate.ModelTemplate.Spec = json.RawMessage(`{"accelerator":[]}`)

	for _, tc := range []struct {
		name         string
		job          *queuedJob
		req          *plannerapi.EnqueueRequest
		edit         func(*models.Job)
		wantStatus   plannerapi.JobStatus
		wantError    string
		wantProvs    []string
		wantCreates  []string
		wantReleases []string
	}{
		{name: "waiting job is submitted without a second provision", job: waiting,
			wantStatus: plannerapi.JobStatusInProgress, wantCreates: []string{"j"}},
		{name: "queued job is provisioned and submitted", job: queued,
			wantStatus: plannerapi.JobStatusInProgress, wantProvs: []string{"j"}, wantCreates: []string{"j"}},
		{name: "queued job without a template or stored request still runs", job: queued, req: noTemplate, edit: withMetadata(""),
			wantStatus: plannerapi.JobStatusInProgress, wantProvs: []string{"j"}, wantCreates: []string{"j"}},
		{name: "queued job without its stored request", job: queued, edit: withMetadata(""),
			wantStatus: plannerapi.JobStatusResourceFailed, wantError: "stored request is missing"},
		{name: "queued job with an unreadable stored request", job: queued, edit: withMetadata("{"),
			wantStatus: plannerapi.JobStatusResourceFailed, wantError: "stored request is unreadable"},
		{name: "queued job whose stored request lost its template", job: queued, edit: withMetadata("{}"),
			wantStatus: plannerapi.JobStatusResourceFailed, wantError: "stored request is unreadable"},
		{name: "queued job whose stored template is another one", job: queued, edit: withMetadata(`{"model_template":{"name":"tpl","version":"v2"}}`),
			wantStatus: plannerapi.JobStatusResourceFailed, wantError: "stored request is unreadable"},
		{name: "queued job whose resource cannot be rebuilt", job: queued, req: badTemplate,
			wantStatus: plannerapi.JobStatusResourceFailed, wantError: "rebuild scheduled resource"},
		{name: "waiting job without a template or stored request", job: waiting, req: noTemplate, edit: withMetadata(""),
			wantStatus: plannerapi.JobStatusResourceFailed, wantError: "stored request is missing", wantReleases: []string{"prov-j"}},
		{name: "waiting job without its stored request", job: waiting, edit: withMetadata(""),
			wantStatus: plannerapi.JobStatusResourceFailed, wantError: "stored request is missing", wantReleases: []string{"prov-j"}},
		{name: "waiting job whose resource cannot be rebuilt", job: waiting, req: badTemplate,
			wantStatus: plannerapi.JobStatusResourceFailed, wantError: "rebuild scheduled resource", wantReleases: []string{"prov-j"}},
		{name: "job stopped during its submission",
			job:        &queuedJob{status: plannerapi.JobStatusResourcePreparing, provisionID: "prov-j", submittingAt: time.Now().UTC()},
			wantStatus: plannerapi.JobStatusSubmitFailed, wantError: "is not submitted again", wantReleases: []string{"prov-j"}},
		{name: "job cancelled and stopped during its submission",
			job:        &queuedJob{status: plannerapi.JobStatusCancelling, provisionID: "prov-j", submittingAt: time.Now().UTC()},
			wantStatus: plannerapi.JobStatusCancelled, wantError: "check for its batch", wantReleases: []string{"prov-j"}},
		{name: "submitted job is only followed",
			job:        &queuedJob{status: plannerapi.JobStatusSubmitting, provisionID: "prov-j", batchID: "batch-j", submittingAt: time.Now().UTC()},
			wantStatus: plannerapi.JobStatusInProgress},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := openStore(t)
			req := tc.req
			if req == nil {
				req = templateReq("j")
			}
			rec := jobToModel(&queuedJob{req: req, status: tc.job.status, provisionID: tc.job.provisionID,
				batchID: tc.job.batchID, submittingAt: tc.job.submittingAt, queuedAt: time.Now().UTC()})
			if tc.edit != nil {
				tc.edit(rec)
			}
			if err := db.UpsertJob(context.Background(), rec); err != nil {
				t.Fatalf("UpsertJob: %v", err)
			}

			prov, bc := &fakeProvisioner{}, &fakeBatchClient{}
			q := startConsole(t, db, prov, bc)
			waitFor(t, defaultTimeout, func() bool {
				return storedJob(t, db, "j").Status == string(tc.wantStatus)
			}, "job never reached "+string(tc.wantStatus))
			time.Sleep(60 * time.Millisecond) // a few more planning rounds
			_ = q.Close()

			got := storedJob(t, db, "j")
			if got.Status != string(tc.wantStatus) || !strings.Contains(got.ErrorMessage, tc.wantError) || (tc.wantError == "") != (got.ErrorMessage == "") {
				t.Errorf("job ended %q with error %q, want %q with %q", got.Status, got.ErrorMessage, tc.wantStatus, tc.wantError)
			}
			creates, _ := bc.snapshot()
			prov.mu.Lock()
			defer prov.mu.Unlock()
			for _, c := range []struct {
				what      string
				got, want []string
			}{
				{"provisioned", prov.provisionCalls, tc.wantProvs},
				{"submitted", creates, tc.wantCreates},
				{"released", prov.releaseCalls, tc.wantReleases},
			} {
				if len(c.got) != len(c.want) || (len(c.want) > 0 && !reflect.DeepEqual(c.got, c.want)) {
					t.Errorf("%s %v, want %v", c.what, c.got, c.want)
				}
			}
		})
	}
}

// hookStore runs before in front of every job write; an error refuses the write.
type hookStore struct {
	store.Store
	before func(*models.Job) error
}

func (s *hookStore) UpsertJob(ctx context.Context, rec *models.Job) error {
	if err := s.before(rec); err != nil {
		return err
	}
	return s.Store.UpsertJob(ctx, rec)
}

func TestSubmissionIsRecordedBeforeBatchIsCreated(t *testing.T) {
	mem := openStore(t)
	var healthy atomic.Bool
	var refused atomic.Int32
	db := &hookStore{Store: mem, before: func(rec *models.Job) error {
		if !healthy.Load() && rec.SubmittingAt != nil {
			refused.Add(1)
			return errors.New("store is down")
		}
		return nil
	}}

	var atCreate atomic.Pointer[models.Job]
	bc := &fakeBatchClient{CreateFn: func(ctx context.Context, _ openai.BatchNewParams, x plannerclient.AIBrixExtraBody) (*openai.Batch, error) {
		rec, _ := mem.GetJob(ctx, x.JobID)
		atCreate.Store(rec)
		return nil, errors.New("rejected")
	}}
	q := startConsole(t, db, &fakeProvisioner{}, bc)
	if _, err := q.Enqueue(context.Background(), templateReq("j")); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	waitFor(t, defaultTimeout, func() bool { return refused.Load() >= 2 }, "submission was not retried")
	if creates, _ := bc.snapshot(); len(creates) != 0 {
		t.Fatalf("submitted %v before the attempt was recorded", creates)
	}

	healthy.Store(true)
	waitFor(t, defaultTimeout, func() bool {
		return storedJob(t, mem, "j").Status == string(plannerapi.JobStatusSubmitFailed)
	}, "rejected job never failed")
	if creates, _ := bc.snapshot(); len(creates) != 1 {
		t.Errorf("submitted %v, want one attempt", creates)
	}
	if rec := atCreate.Load(); rec == nil || rec.SubmittingAt == nil || rec.BatchID != "" {
		t.Errorf("row while the batch was created = %+v, want a recorded attempt without a batch", rec)
	}
	if rec := storedJob(t, mem, "j"); rec.SubmittingAt != nil {
		t.Errorf("rejected job has submitting_at %v, want none", rec.SubmittingAt)
	}
}

func TestCancelWhileSubmissionIsRecordedCreatesNoBatch(t *testing.T) {
	mem := openStore(t)
	var q *Planner
	var once sync.Once
	db := &hookStore{Store: mem, before: func(rec *models.Job) error {
		if rec.SubmittingAt != nil {
			once.Do(func() {
				go func() { _, _ = q.Cancel(context.Background(), "j") }()
				q.mu.RLock()
				job := q.jobs["j"]
				q.mu.RUnlock()
				for deadline := time.Now().Add(defaultTimeout); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
					job.mu.RLock()
					status := job.status
					job.mu.RUnlock()
					if status == plannerapi.JobStatusCancelling {
						return
					}
				}
				t.Error("job was not cancelled") // not Fatal: this runs in a planner goroutine
			})
		}
		return nil
	}}
	bc := &fakeBatchClient{}
	q = startConsole(t, db, &fakeProvisioner{}, bc)
	if _, err := q.Enqueue(context.Background(), templateReq("j")); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	waitFor(t, defaultTimeout, func() bool {
		return storedJob(t, mem, "j").Status == string(plannerapi.JobStatusCancelled)
	}, "job never ended as cancelled")
	if creates, _ := bc.snapshot(); len(creates) != 0 {
		t.Errorf("submitted %v after the job was cancelled", creates)
	}
}

func TestSlowSaveDoesNotEraseSubmissionRecord(t *testing.T) {
	mem := openStore(t)
	started, release := make(chan struct{}), make(chan struct{})
	var writes atomic.Int32
	db := &hookStore{Store: mem, before: func(*models.Job) error {
		if writes.Add(1) == 1 {
			close(started)
			<-release
		}
		return nil
	}}
	q := &Planner{store: db}
	job := &queuedJob{req: templateReq("j"), status: plannerapi.JobStatusResourcePreparing}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); q.persist(context.Background(), job) }()
	<-started
	job.mu.Lock()
	job.submittingAt = time.Now().UTC()
	job.mu.Unlock()
	newer := make(chan struct{})
	go func() { defer wg.Done(); q.persist(context.Background(), job); close(newer) }()
	select {
	case <-newer:
	case <-time.After(100 * time.Millisecond): // the newer save waits its turn
	}
	close(release)
	wg.Wait()

	if storedJob(t, mem, "j").SubmittingAt == nil {
		t.Error("an older save erased the recorded submission attempt")
	}
}
