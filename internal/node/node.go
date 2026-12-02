// m-table-checksum
// Copyright (C) 2026 Frédéric Descamps - lefred
//
// This program is free software; you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation; version 2 of the License.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, write to the Free Software
// Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA 02110-1301 USA.

// Package node wraps a connection to one MySQL or MariaDB server of the
// replication topology and hides the flavor/version specific SQL.
package node

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

type Flavor int

const (
	MySQL Flavor = iota
	MariaDB
)

func (f Flavor) String() string {
	if f == MariaDB {
		return "MariaDB"
	}
	return "MySQL"
}

// Querier is satisfied by *sql.DB, *sql.Conn and *sql.Tx.
type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type Node struct {
	Addr    string
	DB      *sql.DB
	Flavor  Flavor
	Version string
	ver     [3]int

	// EngineBinlog: MariaDB binlog_storage_engine=innodb (12.3+), where
	// BINLOG_GTID_POS() is not available.
	EngineBinlog bool

	// LockWait caps metadata lock waits (lock_wait_timeout) of the sessions
	// opened by Conn, so that a pending DDL makes the tool fail and retry
	// rather than hang. 0: server default.
	LockWait time.Duration
}

var verRe = regexp.MustCompile(`^(\d+)\.(\d+)\.(\d+)`)

// Open connects to addr (host:port) and detects flavor and version.
// Open connects to a node: addr is host:port, or a Unix socket as
// unix:/path or /path.
func Open(ctx context.Context, addr string, o ConnOpts) (*Node, error) {
	cfg := mysql.NewConfig()
	cfg.User = o.User
	cfg.Passwd = o.Password
	var host string
	cfg.Net, cfg.Addr, host = splitAddr(addr)
	cfg.InterpolateParams = true
	cfg.MultiStatements = true // one round trip for "snapshot + read GTID"
	cfg.Timeout = 5 * time.Second
	tlsName, err := o.TLS.driverTLS(host)
	if err != nil {
		return nil, err
	}
	if cfg.Net == "unix" && o.TLS.Mode == "PREFERRED" {
		tlsName = "false" // no TLS on a local socket unless required
	}
	cfg.TLSConfig = tlsName
	cfg.AllowNativePasswords = true
	conn, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(conn)
	db.SetMaxOpenConns(16)
	db.SetConnMaxIdleTime(time.Minute)

	n := &Node{Addr: addr, DB: db}
	var comment string
	if err := db.QueryRowContext(ctx, "SELECT @@version, @@version_comment").Scan(&n.Version, &comment); err != nil {
		db.Close()
		return nil, fmt.Errorf("%s: %w", addr, err)
	}
	if strings.Contains(strings.ToLower(n.Version+comment), "mariadb") {
		n.Flavor = MariaDB
	}
	if n.Flavor == MariaDB {
		var eng sql.NullString
		// unknown variable before 12.3: not an engine binlog
		if db.QueryRowContext(ctx, "SELECT @@GLOBAL.binlog_storage_engine").Scan(&eng) == nil && eng.String != "" {
			n.EngineBinlog = true
		}
	}
	if m := verRe.FindStringSubmatch(n.Version); m != nil {
		for i := 0; i < 3; i++ {
			n.ver[i], _ = strconv.Atoi(m[i+1])
		}
	}
	return n, nil
}

func (n *Node) String() string { return n.Addr }

func (n *Node) Close() error { return n.DB.Close() }

// AtLeast reports whether the server version is >= maj.min.patch.
func (n *Node) AtLeast(maj, min, patch int) bool {
	want := [3]int{maj, min, patch}
	for i := 0; i < 3; i++ {
		if n.ver[i] != want[i] {
			return n.ver[i] > want[i]
		}
	}
	return true
}

// newSyntax: MySQL >= 8.0.22 has REPLICA/SOURCE keywords (and 8.4+ requires them).
func (n *Node) newSyntax() bool { return n.Flavor == MySQL && n.AtLeast(8, 0, 22) }

// ReplicaKW returns the keyword to use in STOP/START ... statements.
func (n *Node) ReplicaKW() string {
	if n.newSyntax() {
		return "REPLICA"
	}
	return "SLAVE"
}

// Conn returns a dedicated session with the settings every checksum needs:
// UTC so TIMESTAMP values compare equal everywhere, REPEATABLE READ so
// consistent snapshots mean something, and no statement timeouts.
func (n *Node) Conn(ctx context.Context) (*sql.Conn, error) {
	c, err := n.DB.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", n.Addr, err)
	}
	stmts := []string{
		"SET SESSION time_zone = '+00:00'",
		"SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
		"SET SESSION net_write_timeout = 600",
		"SET SESSION net_read_timeout = 600",
	}
	if n.Flavor == MySQL {
		stmts = append(stmts, "SET SESSION max_execution_time = 0")
	} else {
		stmts = append(stmts, "SET SESSION max_statement_time = 0")
	}
	if n.LockWait > 0 {
		stmts = append(stmts, fmt.Sprintf("SET SESSION lock_wait_timeout = %d", max(1, int(n.LockWait.Round(time.Second).Seconds()))))
	}
	for _, s := range stmts {
		if _, err := c.ExecContext(ctx, s); err != nil {
			c.Close()
			return nil, fmt.Errorf("%s: %s: %w", n.Addr, s, err)
		}
	}
	return c, nil
}

// RowMaps runs a query and returns every row as a column-name -> value map.
func RowMaps(ctx context.Context, q Querier, query string, args ...any) ([]map[string]string, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out []map[string]string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		m := make(map[string]string, len(cols))
		for i, c := range cols {
			m[c] = vals[i].String
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// Pick returns the first non-empty value among keys (column names changed
// between SLAVE and REPLICA syntax).
func Pick(m map[string]string, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k]; ok && v != "" {
			return v
		}
	}
	return ""
}

// ReplicaStatus returns SHOW REPLICA STATUS for the default channel, or nil
// if the server is not a replica.
func (n *Node) ReplicaStatus(ctx context.Context, q Querier) (map[string]string, error) {
	query := "SHOW SLAVE STATUS"
	if n.newSyntax() {
		query = "SHOW REPLICA STATUS"
	}
	rows, err := RowMaps(ctx, q, query)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", n.Addr, err)
	}
	switch len(rows) {
	case 0:
		return nil, nil
	case 1:
		return rows[0], nil
	default:
		return nil, fmt.Errorf("%s: multi-source replication (%d channels) is not supported", n.Addr, len(rows))
	}
}

// SQLRunning extracts the applier state from a status map.
func SQLRunning(st map[string]string) string {
	return Pick(st, "Replica_SQL_Running", "Slave_SQL_Running")
}

// IORunning extracts the receiver state from a status map.
func IORunning(st map[string]string) string {
	return Pick(st, "Replica_IO_Running", "Slave_IO_Running")
}

// ReplicaHosts lists the replicas registered on this server (needs
// report_host on the replicas).
func (n *Node) ReplicaHosts(ctx context.Context) ([]string, error) {
	query := "SHOW SLAVE HOSTS"
	if n.newSyntax() {
		query = "SHOW REPLICAS"
	}
	rows, err := RowMaps(ctx, n.DB, query)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", n.Addr, err)
	}
	var out []string
	for _, r := range rows {
		host, port := r["Host"], r["Port"]
		if host == "" {
			return nil, fmt.Errorf("%s: replica server_id %s has no report_host, use --replica", n.Addr, Pick(r, "Server_Id", "Server_id"))
		}
		out = append(out, host+":"+port)
	}
	return out, nil
}

// Lag returns the replica's Seconds_Behind_Source (Seconds_Behind_Master).
// ok is false when it is NULL: the applier or the receiver is not running.
func Lag(st map[string]string) (time.Duration, bool) {
	v := Pick(st, "Seconds_Behind_Source", "Seconds_Behind_Master")
	if v == "" {
		return 0, false
	}
	s, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, false
	}
	return time.Duration(s) * time.Second, true
}

// GlobalStatus reads the given status variables (names as in SHOW GLOBAL
// STATUS, case-insensitive).
func (n *Node) GlobalStatus(ctx context.Context, names []string) (map[string]int64, error) {
	out := map[string]int64{}
	if len(names) == 0 {
		return out, nil
	}
	ph := strings.TrimSuffix(strings.Repeat("?,", len(names)), ",")
	args := make([]any, len(names))
	for i, v := range names {
		args[i] = v
	}
	rows, err := RowMaps(ctx, n.DB, "SHOW GLOBAL STATUS WHERE Variable_name IN ("+ph+")", args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", n.Addr, err)
	}
	for _, r := range rows {
		v, err := strconv.ParseInt(r["Value"], 10, 64)
		if err == nil {
			out[strings.ToLower(r["Variable_name"])] = v
		}
	}
	return out, nil
}
