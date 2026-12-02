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

package node

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestOptionFile(t *testing.T) {
	dir := t.TempDir()
	inc := filepath.Join(dir, "inc.cnf")
	_ = os.WriteFile(inc, []byte("[client]\nssl_ca = /etc/ca.pem\n"), 0o600)
	main := filepath.Join(dir, "my.cnf")
	_ = os.WriteFile(main, []byte(`# comment
[mysqld]
user = mysql
[client]
user = checker
password = "p#ss w0rd"
ssl-mode = REQUIRED  # inline comment
!include `+inc+`
[m-table-checksum]
ssl-mode = VERIFY_CA
replica_user = 'ro'
`), 0o600)
	got, err := OptionFile(main, "client", "m-table-checksum")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"user": "checker", "password": "p#ss w0rd", "ssl-mode": "VERIFY_CA",
		"ssl-ca": "/etc/ca.pem", "replica-user": "ro"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v\nwant %v", got, want)
	}
	if _, err := OptionFile(filepath.Join(dir, "missing.cnf"), "client"); err == nil {
		t.Error("missing file accepted")
	}
}

func TestSplitAddr(t *testing.T) {
	for in, want := range map[string][3]string{
		"db1:3306":                {"tcp", "db1:3306", "db1"},
		"[::1]:3306":              {"tcp", "[::1]:3306", "::1"},
		"unix:/run/mysqld/s.sock": {"unix", "/run/mysqld/s.sock", "localhost"},
		"/tmp/mysql.sock":         {"unix", "/tmp/mysql.sock", "localhost"},
	} {
		n, a, h := splitAddr(in)
		if [3]string{n, a, h} != want {
			t.Errorf("%s: got %s %s %s", in, n, a, h)
		}
	}
}

func TestTLSOptsCheck(t *testing.T) {
	o := TLSOpts{}
	if err := o.Check(); err != nil || o.Mode != "PREFERRED" {
		t.Errorf("default: %v %q", err, o.Mode)
	}
	if name, _ := o.driverTLS("h"); name != "preferred" {
		t.Errorf("preferred: %q", name)
	}
	o = TLSOpts{Mode: "disabled"}
	if name, _ := o.driverTLS("h"); name != "false" {
		t.Errorf("disabled: %q", name)
	}
	o = TLSOpts{Mode: "required"}
	if name, err := o.driverTLS("h"); err != nil || name == "preferred" || name == "false" {
		t.Errorf("required: %q %v", name, err)
	}
	for _, bad := range []TLSOpts{{Mode: "VERIFY_CA"}, {Mode: "bogus"}, {Cert: "c.pem"}, {CA: "/nonexistent"}} {
		if err := bad.Check(); err == nil {
			t.Errorf("%+v accepted", bad)
		}
	}
	ca := filepath.Join(t.TempDir(), "ca.pem")
	_ = os.WriteFile(ca, []byte("not a certificate"), 0o600)
	if err := (&TLSOpts{CA: ca}).Check(); err == nil {
		t.Error("a CA file without PEM accepted")
	}
}
