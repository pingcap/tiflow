// Copyright 2022 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.
package checker

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/tidb/pkg/util/dbutil"
	"github.com/pingcap/tiflow/dm/config"
	"github.com/pingcap/tiflow/dm/pkg/binlog"
	"github.com/pingcap/tiflow/dm/pkg/binlog/event"
	"github.com/pingcap/tiflow/dm/pkg/binlog/reader"
	"github.com/pingcap/tiflow/dm/pkg/conn"
	"github.com/pingcap/tiflow/dm/pkg/gtid"
	"github.com/stretchr/testify/require"
)

func TestBinlogDB(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.Nil(t, err)
	ctx := context.Background()

	cases := []struct {
		doDB          string
		ignoreDB      string
		schemas       map[string]struct{}
		state         State
		caseSensitive bool
	}{
		// doDB
		{
			doDB: "do",
			schemas: map[string]struct{}{
				"do": {},
			},
			state: StateSuccess,
		},
		{
			doDB: "do",
			schemas: map[string]struct{}{
				"do":  {},
				"do2": {},
			},
			state: StateFailure,
		},
		{
			doDB: "do",
			schemas: map[string]struct{}{
				"do2": {},
			},
			state: StateFailure,
		},
		{
			doDB: "do,do2",
			schemas: map[string]struct{}{
				"do2": {},
			},
			state: StateSuccess,
		},
		// ignoreDB
		{
			ignoreDB: "ignore",
			schemas: map[string]struct{}{
				"do":     {},
				"ignore": {},
			},
			state: StateFailure,
		},
		{
			ignoreDB: "ignore",
			schemas: map[string]struct{}{
				"do":  {},
				"do2": {},
			},
			state: StateSuccess,
		},
		{
			ignoreDB: "ignore,ignore2",
			schemas: map[string]struct{}{
				"do":      {},
				"ignore2": {},
			},
			state: StateFailure,
		},
		{
			ignoreDB: "ignore,ignore2",
			schemas: map[string]struct{}{
				"ignore3": {},
			},
			state: StateSuccess,
		},
		// case sensitive
		{
			caseSensitive: true,
			doDB:          "Do",
			schemas: map[string]struct{}{
				"do": {},
			},
			state: StateFailure,
		},
		{
			caseSensitive: false,
			doDB:          "Do",
			schemas: map[string]struct{}{
				"do": {},
			},
			state: StateSuccess,
		},
	}

	for _, cs := range cases {
		binlogDBChecker := NewBinlogDBChecker(conn.NewBaseDBForTest(db), &dbutil.DBConfig{}, cs.schemas, cs.caseSensitive)
		versionRow := sqlmock.NewRows([]string{"Variable_name", "Value"}).AddRow("version", "mysql")
		masterStatusRow := sqlmock.NewRows([]string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB", "Executed_Gtid_Set"}).
			AddRow("", 0, cs.doDB, cs.ignoreDB, "")
		mock.ExpectQuery("SHOW GLOBAL VARIABLES LIKE 'version'").WillReturnRows(versionRow)
		mock.ExpectQuery("SHOW MASTER STATUS").WillReturnRows(masterStatusRow)

		r := binlogDBChecker.Check(ctx)
		require.Nil(t, mock.ExpectationsWereMet())
		require.Equal(t, cs.state, r.State)
		// the error message is moved to Errors
		if r.State == StateFailure {
			require.Equal(t, 1, len(r.Errors))
		}
	}
}

func TestMySQLBinlogRowImageChecker(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.Nil(t, err)
	ctx := context.Background()

	cases := []struct {
		version   string
		state     State
		needCheck bool
		rowImage  string
	}{
		// mysql < 5.6.2 don't need check
		{
			version:   "5.6.1-log",
			state:     StateSuccess,
			needCheck: false,
			rowImage:  "",
		},
		// mysql >= 5.6.2  need check - success
		{
			version:   "5.6.2-log",
			state:     StateSuccess,
			needCheck: true,
			rowImage:  "full",
		},
		// mysql >= 5.6.2  need check - failed
		{
			version:   "5.6.2-log",
			state:     StateFailure,
			needCheck: true,
			rowImage:  "NOBLOB",
		},

		// mariadb < 10.1.6 don't need check
		{
			version:   "10.1.5-MariaDB-1~wheezy",
			state:     StateSuccess,
			needCheck: false,
			rowImage:  "",
		},

		// mariadb >= 10.1.6  need check - success
		{
			version:   "10.1.6-MariaDB-1~wheezy",
			state:     StateSuccess,
			needCheck: true,
			rowImage:  "full",
		},
		// mariadb >= 10.1.6  need check - failed
		{
			version:   "10.1.6-MariaDB-1~wheezy",
			state:     StateFailure,
			needCheck: true,
			rowImage:  "NOBLOB",
		},
	}

	for _, cs := range cases {
		binlogDBChecker := NewMySQLBinlogRowImageChecker(db, &dbutil.DBConfig{})
		versionRow := sqlmock.NewRows([]string{"Variable_name", "Value"}).AddRow("version", cs.version)
		mock.ExpectQuery("SHOW GLOBAL VARIABLES LIKE 'version'").WillReturnRows(versionRow)
		if cs.needCheck {
			binlogRowImageRow := sqlmock.NewRows([]string{"Variable_name", "Value"}).AddRow("binlog_row_image", cs.rowImage)
			mock.ExpectQuery("SHOW GLOBAL VARIABLES LIKE 'binlog_row_image'").WillReturnRows(binlogRowImageRow)
		}
		r := binlogDBChecker.Check(ctx)
		require.Nil(t, mock.ExpectationsWereMet())
		require.Equal(t, cs.state, r.State)
	}
}

func TestNeedDeriveGTIDSet(t *testing.T) {
	emptySet, err := gtid.ParserGTID(mysql.MySQLFlavor, "")
	require.NoError(t, err)
	gtidSet, err := gtid.ParserGTID(mysql.MySQLFlavor, "3ccc475b-2343-11e7-be21-6c0b84d59f30:1-8")
	require.NoError(t, err)

	cases := []struct {
		gtidSet mysql.GTIDSet
		meta    *config.Meta
		derive  bool
	}{
		// only the binlog name and position are set.
		{emptySet, &config.Meta{BinLogName: "mysql-bin.000004", BinLogPos: 488}, true},
		{emptySet, &config.Meta{BinLogName: "mysql-bin|000001.000004", BinLogPos: 488}, true},
		// the GTID set is set.
		{gtidSet, &config.Meta{BinLogName: "mysql-bin.000004", BinLogPos: 488}, false},
		{gtidSet, &config.Meta{}, false},
		// no binlog name.
		{emptySet, &config.Meta{}, false},
		// syncer doesn't derive the GTID set for the beginning of a binlog file.
		{emptySet, &config.Meta{BinLogName: "mysql-bin.000004", BinLogPos: 4}, false},
		// the meta of `start-task --start-time`, which syncer doesn't use.
		{emptySet, &config.Meta{BinLogName: binlog.FakeBinlogName}, false},
	}
	for _, cs := range cases {
		require.Equal(t, cs.derive, needDeriveGTIDSet(cs.gtidSet, cs.meta), "meta %+v", cs.meta)
	}
}

func TestDeriveGTIDSetFromStreamer(t *testing.T) {
	const (
		flavor         = mysql.MySQLFlavor
		serverID       = uint32(101)
		uuid           = "3ccc475b-2343-11e7-be21-6c0b84d59f30"
		otherUUID      = "53ea0ed1-9bf8-11e6-8bea-64006a897c73"
		binlogName     = "mysql-bin.000004"
		nextBinlogName = "mysql-bin.000005"
	)
	genRotate := func(latestPos uint32, nextName string) *replication.BinlogEvent {
		ev, err := event.GenRotateEvent(&replication.EventHeader{ServerID: serverID}, latestPos, []byte(nextName), 4)
		require.NoError(t, err)
		return ev
	}
	genTxn := func(latestPos uint32, latestGTID mysql.GTIDSet) *event.DDLDMLResult {
		txn, err := event.GenDDLEvents(flavor, serverID, latestPos, latestGTID, "db", "CREATE DATABASE db", true, false, 0)
		require.NoError(t, err)
		return txn
	}

	// the first binlog file has previous GTIDs `uuid:1-7` and two transactions `uuid:8`, `uuid:9`.
	// The upstream sends a fake RotateEvent with the name of the file when the dump starts.
	previousGTIDs, err := gtid.ParserGTID(flavor, uuid+":1-7")
	require.NoError(t, err)
	latestGTID, err := gtid.ParserGTID(flavor, uuid+":7")
	require.NoError(t, err)
	headerEvents, data, err := event.GenCommonFileHeader(flavor, serverID, previousGTIDs, true, 0)
	require.NoError(t, err)
	txn1 := genTxn(uint32(len(data)), latestGTID)
	txn2 := genTxn(txn1.LatestPos, txn1.LatestGTID)
	firstFile := []*replication.BinlogEvent{genRotate(0, binlogName)}
	firstFile = append(firstFile, headerEvents...)
	firstFile = append(firstFile, txn1.Events...)
	firstFile = append(firstFile, txn2.Events...)

	// then the upstream rotates to the next binlog file, which has three transactions
	// `uuid:10`, `uuid:11` and `uuid:12`.
	rotateEv := genRotate(txn2.LatestPos, nextBinlogName)
	previousGTIDs, err = gtid.ParserGTID(flavor, uuid+":1-9")
	require.NoError(t, err)
	headerEvents, data, err = event.GenCommonFileHeader(flavor, serverID, previousGTIDs, true, 0)
	require.NoError(t, err)
	txn3 := genTxn(uint32(len(data)), txn2.LatestGTID)
	txn4 := genTxn(txn3.LatestPos, txn3.LatestGTID)
	txn5 := genTxn(txn4.LatestPos, txn4.LatestGTID)
	// the end of the last transaction is a position which doesn't exist in the first file.
	require.Greater(t, txn5.LatestPos, rotateEv.Header.LogPos)
	twoFiles := append([]*replication.BinlogEvent{}, firstFile...)
	twoFiles = append(twoFiles, rotateEv, genRotate(0, nextBinlogName))
	twoFiles = append(twoFiles, headerEvents...)
	twoFiles = append(twoFiles, txn3.Events...)
	twoFiles = append(twoFiles, txn4.Events...)
	twoFiles = append(twoFiles, txn5.Events...)

	derive := func(events []*replication.BinlogEvent, pos uint32, queryPurged bool, purged string) (mysql.GTIDSet, error) {
		t.Helper()
		db, mock, err2 := sqlmock.New()
		require.NoError(t, err2)
		defer db.Close()
		if queryPurged {
			mock.ExpectQuery("select @@GLOBAL.gtid_purged").
				WillReturnRows(sqlmock.NewRows([]string{"@@GLOBAL.gtid_purged"}).AddRow(purged))
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		r := reader.NewMockReader()
		go func() {
			for _, ev := range events {
				if r.(*reader.MockReader).PushEvent(ctx, ev) != nil {
					return
				}
			}
		}()

		gtidSet, err2 := deriveGTIDSetFromStreamer(ctx, r, conn.NewBaseDBForTest(db),
			mysql.Position{Name: binlogName, Pos: pos}, 500*time.Millisecond)
		require.NoError(t, mock.ExpectationsWereMet())
		return gtidSet, err2
	}

	// the purged GTID set of the upstream is merged into the GTID set at the position.
	gtidSet, err := derive(twoFiles, txn1.LatestPos, true, uuid+":1-7,"+otherUUID+":1-5")
	require.NoError(t, err)
	expected, err := gtid.ParserGTID(flavor, uuid+":1-8,"+otherUUID+":1-5")
	require.NoError(t, err)
	require.True(t, expected.Equal(gtidSet), "got %s", gtidSet)

	// the position is the end of the last transaction in the file, nothing is purged in the upstream.
	gtidSet, err = derive(twoFiles, txn2.LatestPos, true, "")
	require.NoError(t, err)
	expected, err = gtid.ParserGTID(flavor, uuid+":1-9")
	require.NoError(t, err)
	require.True(t, expected.Equal(gtidSet), "got %s", gtidSet)

	// the position is not the end of a transaction.
	_, err = derive(twoFiles, txn1.LatestPos-1, false, "")
	require.ErrorContains(t, err, "invalid position")

	// the position is beyond the end of the file, and is the end of a transaction in the next file.
	_, err = derive(twoFiles, txn5.LatestPos, false, "")
	require.ErrorContains(t, err, "beyond the end of the binlog file")

	// the position is beyond the end of the file, which is the last binlog file of the upstream.
	_, err = derive(firstFile, txn2.LatestPos+100, false, "")
	require.ErrorContains(t, err, "no binlog event is received")
}
