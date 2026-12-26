package main

import (
	"bytes"
	"regexp"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

func TestBindAddress(t *testing.T) {
	if got := bindAddress("", 9090); got != ":9090" {
		t.Errorf("without flag: got %q, want :9090", got)
	}
	if got := bindAddress("127.0.0.1:1", 9090); got != "127.0.0.1:1" {
		t.Errorf("flag must win: got %q", got)
	}
}

func TestApplyLogFormat(t *testing.T) {
	for format, wantJSON := range map[string]bool{"json": true, "text": false} {
		var out bytes.Buffer
		opts := zap.Options{Development: true, DestWriter: &out}
		applyLogFormat(&opts, format)

		zap.New(zap.UseFlagOptions(&opts)).Info("hello")

		if isJSON := strings.HasPrefix(out.String(), "{"); isJSON != wantJSON {
			t.Errorf("LOG_FORMAT=%s: got %q", format, out.String())
		}
		if !regexp.MustCompile(`\d{4}-\d{2}-\d{2}T`).MatchString(out.String()) {
			t.Errorf("LOG_FORMAT=%s: timestamp must stay readable, got %q", format, out.String())
		}
	}
}

func TestValidateBindAddresses(t *testing.T) {
	tests := []struct {
		name        string
		metricsFlag string
		metricsPort int
		probeFlag   string
		probePort   int
		wantErr     bool
	}{
		{"distinct env ports", "", 8080, "", 8081, false},
		{"flag resolves env collision", ":9090", 8081, "", 8081, false},
		{"flag overrides invalid env port", ":9090", 70000, "", 8081, false},
		{"both disabled with 0", "0", 8080, "0", 8080, false},
		{"full host:port distinct", "127.0.0.1:8080", 8081, "127.0.0.1:8081", 8081, false},
		{"unresolved env collision", "", 8081, "", 8081, true},
		{"flag collision", "127.0.0.1:8080", 8080, "127.0.0.1:8080", 8081, true},
		{"invalid env port", "", 0, "", 8081, true},
		{"port out of range", ":65536", 8080, "", 8081, true},
		{"malformed address", "not-an-addr", 8080, "", 8081, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateBindAddresses(
				bindAddress(tt.metricsFlag, tt.metricsPort),
				bindAddress(tt.probeFlag, tt.probePort),
			)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateBindAddresses() err = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
