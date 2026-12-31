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
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	gormmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"

	pb "github.com/vllm-project/aibrix/apps/console/api/gen/console/v1"
)

// failingMySQL is a database whose writes fail with err, as the real MySQL
// driver reports a server error.
type failingMySQL struct{ err error }

func (c failingMySQL) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c failingMySQL) Driver() driver.Driver                        { return nil }
func (c failingMySQL) Prepare(string) (driver.Stmt, error)          { return nil, errors.New("unused") }
func (c failingMySQL) Close() error                                 { return nil }
func (c failingMySQL) Begin() (driver.Tx, error)                    { return c, nil }
func (c failingMySQL) Commit() error                                { return nil }
func (c failingMySQL) Rollback() error                              { return nil }
func (c failingMySQL) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return nil, c.err
}

func TestCreateModelReportsMySQLWriteErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"duplicate key", &mysqldriver.MySQLError{Number: 1062, SQLState: [5]byte{'2', '3', '0', '0', '0'}, Message: "Duplicate entry 'model-llama' for key 'models.uniq_models_id'"}, codes.AlreadyExists},
		{"duplicate key without the English text", &mysqldriver.MySQLError{Number: 1062}, codes.AlreadyExists},
		{"other server error with the duplicate text", &mysqldriver.MySQLError{Number: 1205, Message: "Duplicate entry"}, codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sqlDB := sql.OpenDB(failingMySQL{err: tt.err})
			t.Cleanup(func() { _ = sqlDB.Close() })
			db, err := gorm.Open(gormmysql.New(gormmysql.Config{Conn: sqlDB, SkipInitializeWithVersion: true}), &gorm.Config{})
			if err != nil {
				t.Fatal(err)
			}
			s, err := newGORMStore(db, strings.Repeat("ab", 32), nil)
			if err != nil {
				t.Fatal(err)
			}
			_, err = s.CreateModel(context.Background(), &pb.Model{Name: "llama"})
			if got := status.Code(err); got != tt.want {
				t.Errorf("CreateModel code = %v, want %v (err: %v)", got, tt.want, err)
			}
		})
	}
}
