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
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
	"github.com/pingcap/tidb/pkg/util/dbutil"
	"github.com/pingcap/tiflow/dm/config"
	"github.com/pingcap/tiflow/dm/config/dbconfig"
	"github.com/pingcap/tiflow/dm/pkg/conn"
	"github.com/stretchr/testify/require"
)

func TestMetaPositionHandshake(t *testing.T) {
	for _, tc := range []struct {
		name   string
		gtid   bool
		cancel bool
	}{
		{"cancel file position", false, true},
		{"cancel GTID", true, true},
		{"silent server", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			timeout := 250 * time.Millisecond
			if tc.cancel {
				timeout = 10 * time.Second
			}
			// Accept TCP but never send a MySQL greeting.
			peer, done := startMetaPositionCheck(ctx, t, tc.gtid, timeout, time.Second)
			if tc.cancel {
				cancel()
			}
			select {
			case result := <-done:
				require.Equal(t, StateFailure, result.State)
				require.Len(t, result.Errors, 1)
				if tc.cancel {
					require.Contains(t, result.Errors[0].ShortErr, context.Canceled.Error())
				} else {
					require.Contains(t, result.Errors[0].ShortErr, "timeout")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("checker blocked waiting for the MySQL greeting")
			}
			_, err := peer.Read(make([]byte, 1))
			require.ErrorIs(t, err, io.EOF)
		})
	}
}

func TestMetaPositionStream(t *testing.T) {
	for _, tc := range []struct {
		name          string
		parentTimeout bool
		disconnect    bool
		gtid          bool
		want          State
	}{
		{name: "idle stream", want: StateSuccess},
		{name: "parent deadline", parentTimeout: true, want: StateFailure},
		{name: "broken stream", disconnect: true, want: StateFailure},
		{name: "broken GTID stream", gtid: true, disconnect: true, want: StateFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			if tc.parentTimeout {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 2500*time.Millisecond)
				defer cancel()
			}
			peer, done := startMetaPositionCheck(ctx, t, tc.gtid, 2*time.Second, 3*time.Second)
			srv := server.NewServer("5.7.42", mysql.DEFAULT_COLLATION_ID, mysql.AUTH_NATIVE_PASSWORD, nil, nil)
			client, err := srv.NewConn(peer, "test", "", server.EmptyHandler{})
			require.NoError(t, err)
			// Acknowledge setup and registration, then leave the stream idle
			// longer than the handshake timeout. Don't answer the KILL connection.
			for {
				packet, err := client.ReadPacket()
				require.NoError(t, err)
				if packet[0] == mysql.COM_BINLOG_DUMP || packet[0] == mysql.COM_BINLOG_DUMP_GTID {
					require.Equal(t, tc.gtid, packet[0] == mysql.COM_BINLOG_DUMP_GTID)
					break
				}
				require.NoError(t, client.WriteValue(nil))
				client.ResetSequence()
			}
			if tc.disconnect {
				require.NoError(t, peer.Close())
			}
			select {
			case result := <-done:
				require.Equal(t, tc.want, result.State, result.Errors)
				if tc.parentTimeout {
					require.Len(t, result.Errors, 1)
					require.Contains(t, result.Errors[0].ShortErr, context.DeadlineExceeded.Error())
				}
			case <-time.After(5 * time.Second):
				t.Fatal("checker blocked closing the binlog stream")
			}
		})
	}
}

type greetingReadConn struct {
	net.Conn
	onRead func()
}

func (c *greetingReadConn) Read(p []byte) (int, error) {
	c.onRead()
	return c.Conn.Read(p)
}

func startMetaPositionCheck(
	ctx context.Context, t *testing.T, gtid bool, handshakeTimeout, eventTimeout time.Duration,
) (net.Conn, <-chan *Result) {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	variables := []string{"Variable_name", "Value"}
	mock.ExpectQuery("SHOW GLOBAL VARIABLES LIKE 'version'").
		WillReturnRows(sqlmock.NewRows(variables).AddRow("version", "5.7.42"))
	mock.ExpectQuery("SHOW SLAVE HOSTS").
		WillReturnRows(sqlmock.NewRows([]string{"Server_id", "Host", "Port", "Master_id", "Slave_UUID"}))
	mock.ExpectQuery("SHOW GLOBAL VARIABLES LIKE 'server_id'").
		WillReturnRows(sqlmock.NewRows(variables).AddRow("server_id", "123"))

	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { listener.Close() })
	meta := &config.Meta{BinLogName: "bin.000001", BinLogPos: 4}
	if gtid {
		meta = &config.Meta{BinLogGTID: "24bc7850-2c16-11e6-a073-0242ac110002:1-10"}
	}
	checker := &MetaPositionChecker{
		db:         conn.NewBaseDBForTest(db),
		sourceCfg:  dbconfig.DBConfig{Host: "127.0.0.1", Port: listener.Addr().(*net.TCPAddr).Port, User: "test"},
		enableGTID: gtid,
		meta:       meta,
	}
	reading := make(chan struct{})
	firstRead := sync.OnceFunc(func() { close(reading) })
	dial := func(d *net.Dialer, ctx context.Context, network, address string) (net.Conn, error) {
		nc, err := d.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &greetingReadConn{Conn: nc, onRead: firstRead}, nil
	}
	done := make(chan *Result, 1)
	go func() { done <- checker.check(ctx, handshakeTimeout, eventTimeout, dial) }()
	require.NoError(t, listener.SetDeadline(time.Now().Add(3*time.Second)))
	peer, err := listener.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { peer.Close() })
	require.NoError(t, peer.SetDeadline(time.Now().Add(5*time.Second)))
	// Accept can return before the client finishes dialing. Only let the
	// caller cancel once go-mysql has entered Read for the greeting.
	select {
	case <-reading:
	case <-time.After(3 * time.Second):
		t.Fatal("client did not start reading the MySQL greeting")
	}
	require.NoError(t, mock.ExpectationsWereMet())
	return peer, done
}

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
