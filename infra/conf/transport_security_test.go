package conf_test

import (
	"encoding/json"
	"testing"

	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/infra/conf"
	"github.com/xtls/xray-core/transport/internet/tls"
)

func TestTLSAllowInsecure(t *testing.T) {
	tlsConf := new(TLSConfig)
	common.Must(json.Unmarshal([]byte(`{"allowInsecure": true, "serverName": "example.com"}`), tlsConf))

	built, err := tlsConf.Build()
	common.Must(err)

	cfg, ok := built.(*tls.Config)
	if !ok {
		t.Fatal("built config is not a tls config")
	}
	if !cfg.AllowInsecure {
		t.Error("allowInsecure is not set on the built config")
	}
	if !cfg.GetTLSConfig().InsecureSkipVerify {
		t.Error("InsecureSkipVerify is not set on the tls config")
	}
}

func TestOutboundWithoutTransportSecurity(t *testing.T) {
	build := func(s string) error {
		c := new(OutboundDetourConfig)
		if err := json.Unmarshal([]byte(s), c); err != nil {
			return err
		}
		_, err := c.Build()
		return err
	}

	for _, input := range []string{
		`{"protocol": "vless", "settings": {"address": "example.com", "port": 443, "id": "27848739-7e62-4138-9fd3-098a63964b6b", "encryption": "none"}}`,
		`{"protocol": "vless", "settings": {"address": "8.8.8.8", "port": 443, "id": "27848739-7e62-4138-9fd3-098a63964b6b", "encryption": "none"}}`,
		`{"protocol": "trojan", "settings": {"address": "example.com", "port": 443, "password": "password"}}`,
		`{"protocol": "trojan", "settings": {"address": "8.8.8.8", "port": 443, "password": "password"}}`,
	} {
		if err := build(input); err != nil {
			t.Errorf("%s: %v", input, err)
		}
	}
}
