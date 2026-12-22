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
