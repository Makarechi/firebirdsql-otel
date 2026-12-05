package trace

import (
	"strings"
	"testing"
)

func TestConfigFromDSNFollowsDriverRules(t *testing.T) {
	for _, test := range []struct {
		name, dsn, address, database, user, password string
	}{
		{"alias", "user:secret@localhost/billing", "localhost:3050", "billing", "user", "secret"},
		{"scheme and port", "firebird://user:secret@db:3051/var/lib/firebird/billing.fdb", "db:3051", "/var/lib/firebird/billing.fdb", "user", "secret"},
		{"ipv6", "user:secret@[::1]/billing", "[::1]:3050", "billing", "user", "secret"},
		{"ipv6 with port", "user:secret@[::1]:3051/billing", "[::1]:3051", "billing", "user", "secret"},
		{"escaped credentials", "user%40name:p%3Aa%40ss@db/billing", "db:3050", "billing", "user@name", "p:a@ss"},
		{"no password", "user@db/billing", "db:3050", "billing", "user", ""},
		{"windows path", "user:secret@db/C:/firebird/billing.fdb", "db:3050", "C:/firebird/billing.fdb", "user", "secret"},
		{"windows lowercase drive", "user:secret@db/c:/firebird/billing.fdb", "db:3050", "c:/firebird/billing.fdb", "user", "secret"},
		// The driver treats any later colon as a Windows drive and sends the path
		// without its leading slash; the Trace filter has to match that name.
		{"unix path with colon", "user:secret@db/srv/firebird/customer:prod.fdb", "db:3050", "srv/firebird/customer:prod.fdb", "user", "secret"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, err := ConfigFromDSN(test.dsn)
			if err != nil {
				t.Fatal(err)
			}
			if c.Address != test.address || c.Database != test.database || c.User != test.user || c.Password != test.password {
				t.Fatalf("got address=%q database=%q user=%q password=%q", c.Address, c.Database, c.User, c.Password)
			}
			if c.Name != "" || c.AuthPlugin != "" || c.WireCrypt != nil {
				t.Fatalf("unexpected defaults: %+v", c)
			}
		})
	}
}

func TestConfigFromDSNUsesSQLAuthenticationSettings(t *testing.T) {
	for _, test := range []struct {
		name, query, plugin string
		wireCrypt           *bool
	}{
		{"legacy auth", "auth_plugin_name=Legacy_Auth&wire_crypt=false", "Legacy_Auth", new(false)},
		{"encrypted SRP", "auth_plugin_name=Srp256&wire_crypt=true", "Srp256", new(true)},
		{"disabled alias", "wire_crypt=disabled", "", new(false)},
		{"empty means driver default", "wire_crypt=", "", new(true)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, err := ConfigFromDSN("user:secret@db/billing?" + test.query)
			if err != nil {
				t.Fatal(err)
			}
			if c.AuthPlugin != test.plugin || c.WireCrypt == nil || *c.WireCrypt != *test.wireCrypt {
				t.Fatalf("got plugin=%q wire_crypt=%v", c.AuthPlugin, c.WireCrypt)
			}
		})
	}
}

func TestConfigFromDSNRejectsUnenforceableOrInvalidSettings(t *testing.T) {
	for _, dsn := range []string{
		"private-user:private-password@db/billing?auth_plugin_list=Srp256",
		"private-user:private-password@db/billing?auth_plugin_list=",
		"private-user:private-password@db/billing?wire_crypt_plugin=ChaCha64",
		"private-user:private-password@db/billing?wire_crypt_plugin=",
		"private-user:private-password@db/billing?wire_crypt=required",
		"private-user:private-password@db/billing?wire_crypt=private-invalid",
		"private-user:private-password@db:private-port/private-path",
		"private-user:private-password@db/",
		"private-user:private-password@db//",
		"private-user:private-password@db",
		"private-user:private-password@/private-path",
		"db/private-path",
		":private-password@db/private-path",
	} {
		t.Run(dsn, func(t *testing.T) {
			_, err := ConfigFromDSN(dsn)
			if err == nil {
				t.Fatal("accepted")
			}
			if strings.Contains(err.Error(), "private-") {
				t.Fatal("error exposes DSN content", err)
			}
		})
	}
}
