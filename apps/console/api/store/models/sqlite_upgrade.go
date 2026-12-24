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

package models

import (
	"fmt"
	"reflect"
	"strings"
	"time"

	"gorm.io/gorm"
)

// sqliteRenamedColumns maps a current column to the name it had while tables
// still used a text primary key.
var sqliteRenamedColumns = map[string]string{
	"usage_stats": "usage",
	"error_msg":   "error_message",
}

// upgradeSQLiteTextKeys rebuilds tables created before row_id became the
// primary key, because SQLite cannot add a primary key to an existing table.
// Every table is copied in one transaction, so a failure leaves the file as it
// was. Tables that already have row_id are left alone.
// Columns the models no longer have are not copied, so their data is lost.
func upgradeSQLiteTextKeys(db *gorm.DB) error {
	if db.Name() != "sqlite" {
		return nil
	}
	return db.Transaction(func(tx *gorm.DB) error {
		for _, model := range registeredModels {
			if err := upgradeSQLiteTable(tx, model); err != nil {
				return err
			}
		}
		return nil
	})
}

func upgradeSQLiteTable(tx *gorm.DB, model any) error {
	stmt := &gorm.Statement{DB: tx}
	if err := stmt.Parse(model); err != nil {
		return err
	}
	table := stmt.Schema.Table

	var names []string
	if err := tx.Raw("SELECT name FROM pragma_table_info(?)", table).Scan(&names).Error; err != nil {
		return err
	}
	oldColumns := make(map[string]bool, len(names))
	for _, name := range names {
		oldColumns[name] = true
	}
	if len(names) == 0 || oldColumns["row_id"] {
		return nil
	}

	var columns, values []string
	for _, field := range stmt.Schema.Fields {
		source := field.DBName
		if !oldColumns[source] {
			source = sqliteRenamedColumns[field.DBName]
		}
		if !oldColumns[source] {
			continue
		}
		value := stmt.Quote(source)
		// Unset times were stored as year 1 or Unix 0; they are NULL now.
		if field.FieldType == reflect.TypeOf((*time.Time)(nil)) {
			value = fmt.Sprintf("CASE WHEN CAST(strftime('%%s', %s) AS INTEGER) <= 0 THEN NULL ELSE %s END", value, value)
		}
		columns = append(columns, stmt.Quote(field.DBName))
		values = append(values, value)
	}

	// Index names are unique per database, so the old ones must go first.
	var indexes []string
	if err := tx.Raw("SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = ? AND sql IS NOT NULL", table).
		Scan(&indexes).Error; err != nil {
		return err
	}
	for _, index := range indexes {
		if err := tx.Exec("DROP INDEX " + stmt.Quote(index)).Error; err != nil {
			return err
		}
	}

	oldTable := table + "_text_key"
	if err := tx.Migrator().RenameTable(table, oldTable); err != nil {
		return err
	}
	if err := tx.Migrator().CreateTable(model); err != nil {
		return err
	}
	if err := tx.Exec(fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM %s ORDER BY rowid",
		stmt.Quote(table), strings.Join(columns, ", "), strings.Join(values, ", "), stmt.Quote(oldTable))).Error; err != nil {
		return fmt.Errorf("failed to copy %s: %w", table, err)
	}
	if oldColumns["replicas"] {
		if err := splitSQLiteReplicas(tx, oldTable); err != nil {
			return err
		}
	}
	return tx.Migrator().DropTable(oldTable)
}

// splitSQLiteReplicas fills min_replicas and max_replicas from the old text
// column, which held "2" or "1[4]".
func splitSQLiteReplicas(tx *gorm.DB, oldTable string) error {
	var rows []struct{ ID, Replicas string }
	if err := tx.Table(oldTable).Select("id", "replicas").Scan(&rows).Error; err != nil {
		return err
	}
	for _, row := range rows {
		// Unreadable text gives 1 and 1, the column defaults.
		minReplicas, maxReplicas, _ := parseReplicas(row.Replicas)
		if err := tx.Model(&Deployment{}).Where("id = ?", row.ID).UpdateColumns(map[string]any{
			"min_replicas": minReplicas,
			"max_replicas": maxReplicas,
		}).Error; err != nil {
			return err
		}
	}
	return nil
}
