// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package common

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	tidbmysql "github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tiflow/cdc/model"
	"github.com/pingcap/tiflow/pkg/integrity"
	"github.com/stretchr/testify/require"
)

func TestQueryRowChecksumWithColdSnapshotMetadata(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	const query = "select tidb_row_checksum() from test.tp_int where id = 1"
	mock.ExpectExec("set @@tidb_snapshot=123").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(query).WillReturnError(&mysql.MySQLError{
		Number:  1235,
		Message: "FUNCTION tidb_row_checksum can only be used as a select field in a fast point plan",
	})
	mock.ExpectQuery(query).WillReturnRows(sqlmock.NewRows([]string{"tidb_row_checksum()"}).AddRow(456))

	require.Equal(t, uint32(456), queryRowChecksumAux(ctx, conn, 123, "test", "tp_int", map[string]interface{}{"id": 1}))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestQueryRowChecksumPersistentError(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	unsupported := &mysql.MySQLError{
		Number:  1235,
		Message: "FUNCTION tidb_row_checksum can only be used as a select field in a fast point plan",
	}
	mock.ExpectExec("set @@tidb_snapshot=123").WillReturnResult(sqlmock.NewResult(0, 0))
	for range 2 {
		mock.ExpectQuery("select tidb_row_checksum() from test.tp_int where id = 1").WillReturnError(unsupported)
	}
	require.Panics(t, func() {
		queryRowChecksumAux(ctx, conn, 123, "test", "tp_int", map[string]interface{}{"id": 1})
	})
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestQueryRowChecksumRetryStillChecksMismatch(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()

	columns := []*model.Column{{Name: "id", Type: tidbmysql.TypeLong, Value: int64(1)}}
	tableInfo := model.BuildTableInfoWithPKNames4Test("test", "tp_int", columns, map[string]struct{}{"id": {}})
	event := &model.RowChangedEvent{
		CommitTs:  123,
		TableInfo: tableInfo,
		Columns:   model.Columns2ColumnDatas(columns, tableInfo),
		Checksum:  &integrity.Checksum{Current: 456},
	}
	const query = "select tidb_row_checksum() from test.tp_int where id = 1"
	mock.ExpectExec("set @@tidb_snapshot=123").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(query).WillReturnError(&mysql.MySQLError{
		Number:  1235,
		Message: "FUNCTION tidb_row_checksum can only be used as a select field in a fast point plan",
	})
	mock.ExpectQuery(query).WillReturnRows(sqlmock.NewRows([]string{"tidb_row_checksum()"}).AddRow(457))

	require.EqualError(t, queryRowChecksum(context.Background(), db, event), "checksum mismatch")
	require.NoError(t, mock.ExpectationsWereMet())
}
