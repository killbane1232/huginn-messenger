package config

import "testing"

func TestLegacyFileDoesNotOverrideRNSDirectory(t *testing.T) {
	const directory = "rns://0123456789abcdef0123456789abcdef"
	c := Config{MuninnAddr: "https://old.example", MuninnServers: []string{" http://old.example ", directory, "invalid"}}
	c.discardLegacyAddresses()
	if c.MuninnAddr != "" || len(c.MuninnServers) != 2 || c.MuninnServers[0] != directory || c.MuninnServers[1] != "invalid" {
		t.Fatal("only retired file addresses should be discarded")
	}
}
