package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestRules(t *testing.T) {
	c, err := parse(`pods:
  - name: m
    port: 8080
  - namespace: ai
    selector:
      model: chat
    port: 9000
external:
  - host: 10.2.3.4
    port: 8080
  - chat.example.org:8888
`, "ai")
	if err != nil {
		t.Fatal(err)
	}
	dns := resolve(c, nil, func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("10.0.0.1")}, nil
	})
	dns = resolve(c, dns, func(context.Context, string, string) ([]netip.Addr, error) { return nil, errors.New("timeout") })
	pods := map[string]pod{"m": {name: "m", labels: map[string]string{"model": "chat"}, ip: netip.MustParseAddr("10.2.3.4")}}
	result, _ := endpoints(c, pods, dns, "")
	if len(result) != 3 || result["10.2.3.4:8080"]["model"] != "chat" || result["10.2.3.4:9000"] == nil {
		t.Fatal(result)
	}
	if _, ok := result["10.0.0.1:8888"]; !ok {
		t.Fatal(result)
	}
	for _, name := range []string{"models.yaml", "endpoints.yaml"} {
		file := filepath.Join(t.TempDir(), name)
		if err := publish(file, result); err != nil {
			t.Fatal(err)
		}
		before, _ := os.Stat(file)
		if err := publish(file, result); err != nil {
			t.Fatal(err)
		}
		after, _ := os.Stat(file)
		if !os.SameFile(before, after) {
			t.Fatal("unchanged file replaced")
		}
		raw, _ := os.ReadFile(file)
		var doc object
		if yaml.Unmarshal(raw, &doc) != nil || !strings.Contains(string(raw), "8888") {
			t.Fatal(string(raw))
		}
		if err := publish(file, nil); err != nil {
			t.Fatal(err)
		}
		empty, _ := os.ReadFile(file)
		if strings.Contains(string(empty), "8888") {
			t.Fatal("stale member")
		}
	}
}

func TestInvalid(t *testing.T) {
	for _, s := range []string{"", "{}", "pods: null", "pods: []\n---\nexternal: []", "pods: [{selector: {}, port: 80}]",
		"pods: [{name: foo, namespace: other, port: 80}]", "pods: [{name: foo, selector: {app: foo}, port: 80}]",
		"pods: [{name: foo, port: 65536}]", "external: [bad]", "external: [host:0]", "external: [127.0.0.1:80]",
		"external: [{host: foo, port: 80, typo: 1}]", "external: [10.0.0.333:80]"} {
		if _, err := parse(s, "ai"); err == nil {
			t.Error(s)
		}
	}
	if _, err := parse("pods: []", "ai"); err != nil {
		t.Fatal(err)
	}
}

func TestWatch(t *testing.T) {
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("fake"), 0600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("fieldSelector") != "metadata.name=pool" || r.Header.Get("Authorization") != "Bearer fake" {
			t.Error("missing selector or token")
		}
		if q.Get("watch") == "" {
			fmt.Fprint(w, `{"metadata":{"resourceVersion":"5"},"items":[{"data":{"upstreams.yaml":"pods: []"}}]}`)
			return
		}
		if q.Get("resourceVersion") != "5" {
			t.Error("missing resource version")
		}
		fmt.Fprintln(w, `{"type":"MODIFIED","object":{"data":{"upstreams.yaml":"external: []"}}}`)
		fmt.Fprintln(w, `{"type":"DELETED","object":{}}`)
		fmt.Fprintln(w, `{"type":"ERROR","object":{"code":410}}`)
	}))
	defer server.Close()
	ch := make(chan update, 4)
	c := client{server.URL, server.Client(), token}
	if c.sync("ai", "configmaps", "pool", ch) == nil || len(ch) != 3 || (<-ch).raw != "pods: []" || (<-ch).raw != "external: []" || (<-ch).raw != "" {
		t.Fatal("bad watch")
	}
}
