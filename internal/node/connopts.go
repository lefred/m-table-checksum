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
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"

	"github.com/go-sql-driver/mysql"
)

// ConnOpts is how to connect to a node.
type ConnOpts struct {
	User, Password string
	TLS            TLSOpts
}

// TLSOpts follows the mysql client's --ssl-* options.
type TLSOpts struct {
	Mode          string // DISABLED, PREFERRED, REQUIRED, VERIFY_CA, VERIFY_IDENTITY ("": PREFERRED, VERIFY_CA with a CA)
	CA, Cert, Key string // PEM files
	certs         []tls.Certificate
	roots         *x509.CertPool
	loaded        bool
}

var tlsModes = map[string]bool{"DISABLED": true, "PREFERRED": true, "REQUIRED": true, "VERIFY_CA": true, "VERIFY_IDENTITY": true}

// Check normalises the mode and loads the certificate files once.
func (o *TLSOpts) Check() error {
	o.Mode = strings.ToUpper(strings.ReplaceAll(o.Mode, "-", "_"))
	if o.Mode == "" {
		o.Mode = "PREFERRED"
		if o.CA != "" {
			o.Mode = "VERIFY_CA" // as the mysql client does
		}
	}
	if !tlsModes[o.Mode] {
		return fmt.Errorf("--ssl-mode %q: want DISABLED, PREFERRED, REQUIRED, VERIFY_CA or VERIFY_IDENTITY", o.Mode)
	}
	if (o.Mode == "VERIFY_CA" || o.Mode == "VERIFY_IDENTITY") && o.CA == "" {
		return fmt.Errorf("--ssl-mode %s needs --ssl-ca", o.Mode)
	}
	if (o.Cert == "") != (o.Key == "") {
		return errors.New("--ssl-cert and --ssl-key go together")
	}
	if o.CA != "" {
		pem, err := os.ReadFile(o.CA)
		if err != nil {
			return fmt.Errorf("--ssl-ca: %w", err)
		}
		o.roots = x509.NewCertPool()
		if !o.roots.AppendCertsFromPEM(pem) {
			return fmt.Errorf("--ssl-ca %s: no PEM certificate", o.CA)
		}
	}
	if o.Cert != "" {
		c, err := tls.LoadX509KeyPair(o.Cert, o.Key)
		if err != nil {
			return fmt.Errorf("--ssl-cert/--ssl-key: %w", err)
		}
		o.certs = []tls.Certificate{c}
	}
	o.loaded = true
	return nil
}

var (
	tlsMu  sync.Mutex
	tlsSeq int
)

// driverTLS returns the go-sql-driver TLSConfig value for a host.
func (o *TLSOpts) driverTLS(host string) (string, error) {
	if !o.loaded {
		if err := o.Check(); err != nil {
			return "", err
		}
	}
	var cfg *tls.Config
	switch o.Mode {
	case "DISABLED":
		return "false", nil
	case "PREFERRED":
		if o.certs == nil {
			return "preferred", nil // TLS when the server offers it, unverified
		}
		cfg = &tls.Config{InsecureSkipVerify: true}
	case "REQUIRED":
		cfg = &tls.Config{InsecureSkipVerify: true}
	case "VERIFY_CA":
		// chain checked against the CA, host name not checked
		roots := o.roots
		cfg = &tls.Config{InsecureSkipVerify: true,
			VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
				if len(raw) == 0 {
					return errors.New("server sent no certificate")
				}
				certs := make([]*x509.Certificate, len(raw))
				for i, r := range raw {
					c, err := x509.ParseCertificate(r)
					if err != nil {
						return err
					}
					certs[i] = c
				}
				inter := x509.NewCertPool()
				for _, c := range certs[1:] {
					inter.AddCert(c)
				}
				_, err := certs[0].Verify(x509.VerifyOptions{Roots: roots, Intermediates: inter})
				return err
			}}
	case "VERIFY_IDENTITY":
		cfg = &tls.Config{RootCAs: o.roots, ServerName: host}
	}
	cfg.Certificates = o.certs
	cfg.MinVersion = tls.VersionTLS12
	tlsMu.Lock()
	tlsSeq++
	name := fmt.Sprintf("mtc-%d", tlsSeq)
	tlsMu.Unlock()
	if err := mysql.RegisterTLSConfig(name, cfg); err != nil {
		return "", err
	}
	return name, nil
}

// splitAddr returns the driver network and address of a node address:
// host:port, or a Unix socket as unix:/path or /path.
func splitAddr(addr string) (network, address, host string) {
	switch {
	case strings.HasPrefix(addr, "unix:"):
		return "unix", strings.TrimPrefix(addr, "unix:"), "localhost"
	case strings.HasPrefix(addr, "/"):
		return "unix", addr, "localhost"
	}
	h, _, err := net.SplitHostPort(addr)
	if err != nil {
		h = addr
	}
	return "tcp", addr, h
}

// OptionFile reads the given groups of a MySQL option file (my.cnf syntax),
// later groups overriding earlier ones. Keys are lower case with "-", as on
// the command line. !include and !includedir are followed.
func OptionFile(path string, groups ...string) (map[string]string, error) {
	want := map[string]int{}
	for i, g := range groups {
		want[g] = i
	}
	type kv struct {
		prio     int
		key, val string
	}
	var found []kv
	var read func(path string, depth int) error
	read = func(path string, depth int) error {
		if depth > 8 {
			return fmt.Errorf("%s: includes nested too deep", path)
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		group := ""
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			switch {
			case line == "" || line[0] == '#' || line[0] == ';':
				continue
			case strings.HasPrefix(line, "!includedir"):
				dir := strings.TrimSpace(strings.TrimPrefix(line, "!includedir"))
				ents, _ := os.ReadDir(dir)
				for _, e := range ents {
					if n := e.Name(); strings.HasSuffix(n, ".cnf") {
						if err := read(dir+"/"+n, depth+1); err != nil {
							return err
						}
					}
				}
				continue
			case strings.HasPrefix(line, "!include"):
				if err := read(strings.TrimSpace(strings.TrimPrefix(line, "!include")), depth+1); err != nil {
					return err
				}
				continue
			case line[0] == '[':
				group = strings.ToLower(strings.TrimSpace(strings.Trim(line, "[]")))
				continue
			}
			prio, ok := want[group]
			if !ok {
				continue
			}
			k, v, _ := strings.Cut(line, "=")
			k = strings.ToLower(strings.ReplaceAll(strings.TrimSpace(k), "_", "-"))
			v = strings.TrimSpace(v)
			if len(v) >= 2 && (v[0] == '"' && v[len(v)-1] == '"' || v[0] == '\'' && v[len(v)-1] == '\'') {
				v = v[1 : len(v)-1]
			} else if i := strings.Index(v, " #"); i >= 0 {
				v = strings.TrimSpace(v[:i])
			}
			found = append(found, kv{prio, k, v})
		}
		return sc.Err()
	}
	if err := read(path, 0); err != nil {
		return nil, err
	}
	out := map[string]string{}
	for p := 0; p < len(groups); p++ {
		for _, x := range found {
			if x.prio == p {
				out[x.key] = x.val
			}
		}
	}
	return out, nil
}
