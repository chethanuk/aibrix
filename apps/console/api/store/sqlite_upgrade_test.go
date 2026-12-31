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

package store

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	pb "github.com/vllm-project/aibrix/apps/console/api/gen/console/v1"
)

var sqliteTestKey = strings.Repeat("0", 64)

// oldSQLiteDB builds a database from testdata/sqlite_text_primary_key.sql, a
// dump of a file written by the store before row_id became the primary key.
func oldSQLiteDB(t *testing.T, extraSQL string) string {
	t.Helper()
	dump, err := os.ReadFile("testdata/sqlite_text_primary_key.sql")
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	path := filepath.Join(t.TempDir(), "console.db")
	execSQLite(t, path, string(dump)+extraSQL)
	return path
}

func execSQLite(t *testing.T, path, stmts string) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(stmts); err != nil {
		t.Fatalf("exec sqlite: %v", err)
	}
}

// querySQLite returns one "column=value|" string per row, without NULLs.
func querySQLite(t *testing.T, path, query string) []string {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = db.Close() }()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns %q: %v", query, err)
	}
	var out []string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("scan %q: %v", query, err)
		}
		line := ""
		for i, v := range vals {
			if v.Valid {
				line += cols[i] + "=" + v.String + "|"
			}
		}
		out = append(out, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows %q: %v", query, err)
	}
	return out
}

var createTableName = regexp.MustCompile("sql=CREATE TABLE [`\"](\\w+)[`\"] *\\(")

// schemaOf returns the SQL of every table and index. GORM rebuilds each table
// that has rows on every open, which writes "jobs"  ( where a new table has
// `jobs` (, and drops the space after a comma. Only those two are evened out.
func schemaOf(t *testing.T, path string) []string {
	t.Helper()
	lines := querySQLite(t, path, "SELECT type, name, sql FROM sqlite_master ORDER BY type, name")
	for i := range lines {
		lines[i] = createTableName.ReplaceAllString(lines[i], "sql=CREATE TABLE $1 (")
		lines[i] = strings.ReplaceAll(lines[i], ", ", ",")
	}
	return lines
}

// dumpSQLite returns the schema and every row, so two files can be compared.
func dumpSQLite(t *testing.T, path string) []string {
	t.Helper()
	out := schemaOf(t, path)
	for _, line := range querySQLite(t, path, "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name") {
		table := strings.TrimSuffix(strings.TrimPrefix(line, "name="), "|")
		for _, row := range querySQLite(t, path, "SELECT * FROM `"+table+"` ORDER BY rowid") {
			out = append(out, table+": "+row)
		}
	}
	return out
}

func openSQLite(t *testing.T, path string) *GORMStore {
	t.Helper()
	s, err := NewSQLiteStore(path, sqliteTestKey, nil)
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	return s
}

func TestSQLiteUpgradeKeepsRows(t *testing.T) {
	ctx := context.Background()
	s := openSQLite(t, oldSQLiteDB(t, ""))
	t.Cleanup(func() { _ = s.Close() })

	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	tests := []struct {
		name string
		read func(t *testing.T) any
		want any
	}{
		{"deployment replicas become min and max", func(t *testing.T) any {
			got := map[string]string{}
			for _, id := range []string{"dep-1", "dep-2", "dep-3"} {
				d, err := s.GetDeployment(ctx, id)
				must(t, err)
				got[d.Name] = d.Replicas + " " + d.Status
			}
			return got
		}, map[string]string{"dep-plain": "3[3] Ready", "dep-range": "1[4] Ready", "dep-empty": "1[1] Deploying"}},
		{"finished job keeps usage and leaves unset times unset", func(t *testing.T) any {
			j, err := s.GetJob(ctx, "job-done")
			must(t, err)
			p, err := j.ToPB()
			must(t, err)
			return []int64{p.Usage.GetInputTokens(), int64(p.RequestCounts.GetTotal()), p.CreatedAt, p.QueuedAt, p.CompletedAt, p.FailedAt, p.ExpiresAt, p.CancelRequestedAt}
		}, []int64{7, 3, 1777863721, 1777863721, 1777867321, 0, 0, 0}},
		{"failed job keeps its error message", func(t *testing.T) any {
			j, err := s.GetJob(ctx, "job-failed")
			must(t, err)
			p, err := j.ToPB()
			must(t, err)
			return []any{p.ErrorMessage, p.ResourceFailedAt, p.CreatedAt, p.ExpiresAt, j.ExpiresAt == nil}
		}, []any{"no capacity", int64(1777863781), int64(0), int64(0), true}},
		{"api key", func(t *testing.T) any {
			keys, err := s.ListAPIKeys(ctx)
			must(t, err)
			return namesOf(keys, (*pb.APIKey).GetName)
		}, []string{"ci-key"}},
		{"secret", func(t *testing.T) any {
			secrets, err := s.ListSecrets(ctx, "")
			must(t, err)
			return namesOf(secrets, (*pb.Secret).GetName)
		}, []string{"hf-token"}},
		{"quota", func(t *testing.T) any {
			quotas, err := s.ListQuotas(ctx, "")
			must(t, err)
			return namesOf(quotas, (*pb.Quota).GetQuotaId)
		}, []string{"gpu-a10"}},
		{"model", func(t *testing.T) any {
			ms, err := s.ListModels(ctx, "", "")
			must(t, err)
			return namesOf(ms, (*pb.Model).GetName)
		}, []string{"Llama 3"}},
		{"both template versions", func(t *testing.T) any {
			tpls, err := s.ListModelDeploymentTemplates(ctx, "model-1", "", "tpl")
			must(t, err)
			got := map[string]bool{}
			for _, tpl := range tpls {
				got[tpl.Version] = true
			}
			return got
		}, map[string]bool{"v1": true, "v2": true}},
		{"provisions, with the deleted one still deleted", func(t *testing.T) any {
			live, err := s.ExistsProvision(ctx, "prov-1")
			must(t, err)
			deleted, err := s.ExistsProvision(ctx, "prov-2")
			must(t, err)
			return []bool{live, deleted}
		}, []bool{true, false}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.read(t); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func namesOf[T any](items []T, name func(T) string) []string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, name(item))
	}
	return out
}

func TestSQLiteUpgradeRunsOnce(t *testing.T) {
	path := oldSQLiteDB(t, "")
	if err := openSQLite(t, path).Close(); err != nil {
		t.Fatal(err)
	}
	// Rebuilding the table again would drop a column the models do not have.
	execSQLite(t, path, "ALTER TABLE jobs ADD COLUMN marker text; UPDATE jobs SET marker = 'x';")
	want := dumpSQLite(t, path)
	if err := openSQLite(t, path).Close(); err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(want, dumpSQLite(t, path)); diff != "" {
		t.Errorf("second open changed the file (-want +got):\n%s", diff)
	}
}

func TestSQLiteUpgradeFailureKeepsOldFile(t *testing.T) {
	// The leftover table blocks the rename of quotas, after other tables have
	// already been copied.
	path := oldSQLiteDB(t, "CREATE TABLE quotas_text_key (id text);")
	want := dumpSQLite(t, path)
	if s, err := NewSQLiteStore(path, sqliteTestKey, nil); err == nil {
		_ = s.Close()
		t.Fatal("NewSQLiteStore succeeded, want an error")
	}
	if diff := cmp.Diff(want, dumpSQLite(t, path)); diff != "" {
		t.Fatalf("failed upgrade changed the file (-want +got):\n%s", diff)
	}

	execSQLite(t, path, "DROP TABLE quotas_text_key;")
	s := openSQLite(t, path)
	defer func() { _ = s.Close() }()
	quotas, err := s.ListQuotas(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(quotas) != 1 {
		t.Errorf("got %d quotas after the retry, want 1", len(quotas))
	}
}

func TestSQLiteUpgradeMatchesFreshSchema(t *testing.T) {
	schema := func(path string) []string {
		if err := openSQLite(t, path).Close(); err != nil {
			t.Fatal(err)
		}
		return schemaOf(t, path)
	}
	got := schema(oldSQLiteDB(t, ""))
	want := schema(filepath.Join(t.TempDir(), "fresh.db"))
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("upgraded schema differs from a fresh one (-want +got):\n%s", diff)
	}
}

// TestSQLiteUpgradeKeepsValues compares every old column with the upgraded
// file, straight after the upgrade and after a second open.
func TestSQLiteUpgradeKeepsValues(t *testing.T) {
	// replicas became two columns, checked in TestSQLiteUpgradeKeepsRows;
	// usage_percentage is computed now.
	gone := map[string]bool{"deployments.replicas": true, "quotas.usage_percentage": true}
	renamed := map[string]string{"jobs.usage": "usage_stats", "jobs.error_message": "error_msg"}

	tests := []struct {
		table string
		rows  int
	}{
		{"api_keys", 1},
		{"deployments", 3},
		{"jobs", 2},
		{"model_deployment_templates", 2},
		{"models", 1},
		{"provision_results", 2},
		{"quotas", 1},
		{"secrets", 1},
	}
	oldPath, path := oldSQLiteDB(t, ""), oldSQLiteDB(t, "")
	for _, open := range []string{"first open", "second open"} {
		if err := openSQLite(t, path).Close(); err != nil {
			t.Fatal(err)
		}
		for _, tt := range tests {
			t.Run(open+"/"+tt.table, func(t *testing.T) {
				var oldColumns, newColumns []string
				for _, line := range querySQLite(t, oldPath, "SELECT name, type FROM pragma_table_info('"+tt.table+"')") {
					name, typ, _ := strings.Cut(strings.TrimPrefix(line, "name="), "|type=")
					if gone[tt.table+"."+name] {
						continue
					}
					newName := name
					if r := renamed[tt.table+"."+name]; r != "" {
						newName = r
					}
					value := "quote(`" + name + "`)"
					if typ == "datetime|" {
						// Year 1 and Unix 0 meant "not set".
						value = "CASE WHEN `" + name + "` LIKE '0001-01-01%' OR `" + name + "` LIKE '1970-01-01 00:00:00%' THEN 'NULL' ELSE " + value + " END"
					}
					oldColumns = append(oldColumns, value+" AS `"+newName+"`")
					newColumns = append(newColumns, "quote(`"+newName+"`) AS `"+newName+"`")
				}
				old := querySQLite(t, oldPath, "SELECT "+strings.Join(oldColumns, ", ")+" FROM "+tt.table+" ORDER BY rowid")
				got := querySQLite(t, path, "SELECT "+strings.Join(newColumns, ", ")+" FROM "+tt.table+" ORDER BY rowid")
				if len(old) != tt.rows {
					t.Fatalf("fixture has %d rows, want %d", len(old), tt.rows)
				}
				if !reflect.DeepEqual(got, old) {
					t.Errorf("values changed:\ngot  %q\nwant %q", got, old)
				}
			})
		}
	}
}

func TestSQLiteFreshDatabaseKeepsRows(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "fresh.db")
	s := openSQLite(t, path)
	created, err := s.CreateDeployment(ctx, &pb.CreateDeploymentRequest{Name: "new", MinReplicas: 2, MaxReplicas: 5})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = openSQLite(t, path)
	defer func() { _ = s.Close() }()
	got, err := s.GetDeployment(ctx, created.Id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "new" || got.Replicas != "2[5]" {
		t.Errorf("got %q with replicas %q, want new with 2[5]", got.Name, got.Replicas)
	}
}
