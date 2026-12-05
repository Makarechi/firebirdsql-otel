package trace

import (
	"errors"
	"net"
	"net/url"
	"strings"
)

// ConfigFromDSN derives a collector's Services API connection from the SQL DSN
// of the traced pool, following the github.com/nakagami/firebirdsql DSN rules:
// the same host and port (3050 by default), the database name exactly as that
// driver sends it, the DSN credentials, auth_plugin_name and wire_crypt.
// Aliases are kept: the Trace filter must match the name the pool connects with.
//
// The Services API connection cannot enforce the auth_plugin_list and
// wire_crypt_plugin allow-lists or wire_crypt=required, so a DSN that sets any
// of them is rejected instead of opening a weaker second connection. Errors
// never contain the DSN. The caller sets Name and may replace User and Password
// with a dedicated diagnostic account.
func ConfigFromDSN(dsn string) (Config, error) {
	if !strings.HasPrefix(dsn, "firebird://") {
		dsn = "firebird://" + dsn
	}
	u, err := url.Parse(dsn)
	if err != nil || u.User == nil || u.User.Username() == "" || u.Hostname() == "" {
		return Config{}, errors.New("trace: invalid DSN")
	}
	database := driverDatabaseName(u.Path)
	if strings.TrimLeft(database, "/") == "" {
		return Config{}, errors.New("trace: DSN has no database name")
	}
	query := u.Query()
	if _, ok := query["auth_plugin_list"]; ok {
		return Config{}, errors.New("trace: DSN authentication allow-list cannot be enforced")
	}
	if _, ok := query["wire_crypt_plugin"]; ok {
		return Config{}, errors.New("trace: DSN encryption allow-list cannot be enforced")
	}
	c := Config{
		Address:    u.Host,
		Database:   database,
		User:       u.User.Username(),
		AuthPlugin: query.Get("auth_plugin_name"),
	}
	c.Password, _ = u.User.Password()
	if _, _, err := net.SplitHostPort(c.Address); err != nil {
		c.Address = net.JoinHostPort(u.Hostname(), "3050")
	}
	if values, ok := query["wire_crypt"]; ok {
		var enabled bool
		switch strings.ToLower(strings.TrimSpace(values[0])) {
		case "false", "0", "disabled":
		case "", "true", "1", "enabled":
			enabled = true
		default:
			// "required" or an unknown value: the collector cannot enforce it.
			return Config{}, errors.New("trace: DSN wire_crypt policy cannot be enforced")
		}
		c.WireCrypt = &enabled
	}
	return c, nil
}

// driverDatabaseName repeats parseDSN of github.com/nakagami/firebirdsql
// (identical from v0.9.21 to v0.9.24), quirks included: a path without a second
// slash is an alias and loses its leading slash, and so does any path with a
// colon after its first two characters, which the driver takes for a Windows
// drive. The collector must use the very name the SQL connection sends.
func driverDatabaseName(path string) string {
	if len(path) > 1 && !strings.ContainsRune(path[1:], '/') {
		path = path[1:]
	}
	if len(path) > 2 && strings.ContainsRune(path[2:], ':') {
		path = path[1:]
	}
	return path
}
