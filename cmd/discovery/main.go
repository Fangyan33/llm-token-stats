// Discovery watches one pool ConfigMap and one authorized model namespace.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

const path = "/eds/models.yaml"
const pickerPath = "/eds/endpoints.yaml"

type members map[string]map[string]string

type podRule struct {
	Namespace string
	Name      string
	Selector  map[string]string
	Port      uint16
	Health    *healthCheck `yaml:"health_check"`
}
type external struct {
	Host   string
	Port   uint16
	Health *healthCheck `yaml:"health_check"`
}

// YAML accepts both host:port strings and explicit host/port mappings.
func (e *external) UnmarshalText(text []byte) error {
	host, raw, err := net.SplitHostPort(string(text))
	if err != nil {
		return err
	}
	port, err := strconv.ParseUint(raw, 10, 16)
	if err != nil {
		return err
	}
	e.Host, e.Port = host, uint16(port)
	return nil
}

type config struct {
	Pods     []podRule
	External []external
}

var dnsLabel = regexp.MustCompile("^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")
var label = regexp.MustCompile("^[a-zA-Z0-9]([a-zA-Z0-9_.-]{0,61}[a-zA-Z0-9])?$")

func validName(s string) bool {
	if len(s) > 253 {
		return false
	}
	for _, part := range strings.Split(s, ".") {
		if !dnsLabel.MatchString(part) {
			return false
		}
	}
	return true
}

func validSelector(sel map[string]string) bool {
	for k, v := range sel {
		prefix, key, ok := strings.Cut(k, "/")
		if !ok {
			key = k
		}
		if ok && !validName(prefix) || !label.MatchString(key) || v != "" && !label.MatchString(v) {
			return false
		}
	}
	return true
}

func parse(raw, ns string) (config, error) {
	var c config
	d := yaml.NewDecoder(strings.NewReader(raw))
	d.KnownFields(true)
	bad := errors.New("invalid upstreams.yaml")
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF || c.Pods == nil && c.External == nil {
		return config{}, bad
	}
	for _, p := range c.Pods {
		if p.Namespace != "" && p.Namespace != ns || p.Port == 0 || !p.Health.valid() {
			return config{}, bad
		}
		if p.Name != "" {
			if p.Selector != nil || !validName(p.Name) {
				return config{}, bad
			}
		} else if len(p.Selector) == 0 || !validSelector(p.Selector) {
			return config{}, bad
		}
	}
	for i, e := range c.External {
		host := strings.ToLower(e.Host)
		if e.Port == 0 || !e.Health.valid() || !validName(strings.TrimSuffix(host, ".")) {
			return config{}, bad
		}
		if ip, err := netip.ParseAddr(host); err == nil {
			if !usable(ip) {
				return config{}, bad
			}
		} else if strings.Trim(host, "0123456789.") == "" {
			return config{}, bad
		}
		c.External[i].Host = host
	}
	return c, nil
}

func usable(ip netip.Addr) bool {
	return ip.Is4() && !ip.IsLoopback() && !ip.IsUnspecified() && !ip.IsMulticast() && !ip.IsLinkLocalUnicast()
}

type pod struct {
	name   string
	labels map[string]string
	ip     netip.Addr
}

func (p pod) matches(r podRule) bool {
	if r.Name != "" {
		return p.name == r.Name
	}
	for k, v := range r.Selector {
		if value, ok := p.labels[k]; !ok || value != v {
			return false
		}
	}
	return true
}

type resolver func(context.Context, string, string) ([]netip.Addr, error)

// Keep the last successful addresses only for names still in this configuration.
func resolve(c config, previous map[string][]netip.Addr, lookup resolver) map[string][]netip.Addr {
	result := map[string][]netip.Addr{}
	var names []string
	for _, e := range c.External {
		if _, ok := result[e.Host]; ok {
			continue
		}
		if ip, err := netip.ParseAddr(e.Host); err == nil {
			result[e.Host] = []netip.Addr{ip}
			continue
		}
		result[e.Host] = previous[e.Host]
		names = append(names, e.Host)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var mu sync.Mutex
	var wg sync.WaitGroup
	jobs := make(chan string)
	for range min(len(names), 16) {
		wg.Go(func() {
			for name := range jobs {
				ips, err := lookup(ctx, "ip4", name)
				if err == nil && len(ips) > 0 {
					mu.Lock()
					result[name] = ips
					mu.Unlock()
				}
			}
		})
	}
	for _, name := range names {
		jobs <- name
	}
	close(jobs)
	wg.Wait()
	return result
}

func endpoints(c config, pods map[string]pod, dns map[string][]netip.Addr, self string) (members, map[string]probe) {
	checks := map[string]probe{}
	set := members{}
	add := func(ip netip.Addr, port uint16, labels map[string]string, health *healthCheck) {
		if usable(ip) && ip.String() != self {
			key := netip.AddrPortFrom(ip, port).String()
			checks[key] = health.settings(port)
			if _, exists := set[key]; !exists || labels != nil {
				set[key] = labels
			}
		}
	}
	for _, r := range c.Pods {
		for _, p := range pods {
			if p.matches(r) {
				add(p.ip, r.Port, p.labels, r.Health)
			}
		}
	}
	for _, e := range c.External {
		for _, ip := range dns[e.Host] {
			add(ip, e.Port, nil, e.Health)
		}
	}
	return set, checks
}

type object = map[string]any

func publish(file string, endpoints members) error {
	addresses := slices.Sorted(maps.Keys(endpoints))
	if filepath.Base(file) == "endpoints.yaml" {
		entries := make([]object, 0, len(addresses))
		for _, addr := range addresses {
			ip, port, _ := net.SplitHostPort(addr)
			entries = append(entries, object{"name": "model-" + strings.ReplaceAll(ip, ".", "-") + "-" + port, "address": ip, "port": port, "labels": endpoints[addr]})
		}
		return write(file, object{"endpoints": entries}, len(addresses))
	}
	var hosts []object
	for _, addr := range addresses {
		ip, port, _ := net.SplitHostPort(addr)
		n, _ := strconv.Atoi(port)
		hosts = append(hosts, object{"endpoint": object{"address": object{"socket_address": object{"address": ip, "port_value": n}}}})
	}
	assignment := object{"@type": "type.googleapis.com/envoy.config.endpoint.v3.ClusterLoadAssignment", "cluster_name": "models"}
	if len(hosts) > 0 {
		assignment["endpoints"] = []object{{"lb_endpoints": hosts}}
	}
	return write(file, object{"version_info": fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(addresses, ",")))), "resources": []object{assignment}}, len(addresses))
}

func write(file string, doc object, count int) error {
	data, err := yaml.Marshal(doc)
	if err != nil {
		return err
	}
	if old, err := os.ReadFile(file); err == nil && bytes.Equal(old, data) {
		return nil
	}
	tmp, err := os.CreateTemp(filepath.Dir(file), ".eds-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	if err == nil {
		err = tmp.Chmod(0644)
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), file); err == nil {
		log.Printf("published %s endpoints=%d", file, count)
	}
	return err
}

func main() {
	file := path
	if os.Getenv("PICKER") == "true" {
		file = pickerPath
	}
	if len(os.Args) == 2 && os.Args[1] == "init" {
		if err := publish(file, nil); err != nil {
			log.Fatal(err)
		}
		return
	}
	ns, modelNS, name := os.Getenv("NAMESPACE"), os.Getenv("MODEL_NAMESPACE"), os.Getenv("CONFIG_MAP")
	client := newClient()
	changes := make(chan update, 32)
	go client.watch(ns, "configmaps", name, changes)
	go client.watch(modelNS, "pods", "", changes)
	health := newHealthPool()
	var all, last members
	var cfg *config
	var pods map[string]pod
	var dns map[string][]netip.Addr
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		refresh := false
		reconcile := true
		select {
		case <-health.changed:
			reconcile = false
		case event := <-changes:
			if event.kind == "pods" {
				if event.reset != nil {
					pods = event.reset
				} else if event.p.ip.IsValid() {
					pods[event.p.name] = event.p
				} else {
					delete(pods, event.p.name)
				}
			} else {
				next, err := parse(event.raw, modelNS)
				if err != nil {
					log.Print("missing or invalid upstreams.yaml, retaining previous configuration")
					continue
				}
				cfg = &next
				refresh = true
			}
		case <-ticker.C:
			refresh = true
		}
		if reconcile {
			if cfg == nil {
				continue
			}
			if refresh {
				dns = resolve(*cfg, dns, net.DefaultResolver.LookupNetIP)
			}
			if pods == nil && len(cfg.Pods) > 0 {
				continue
			}
			var checks map[string]probe
			all, checks = endpoints(*cfg, pods, dns, os.Getenv("POD_IP"))
			health.sync(checks)
		}
		next := health.available(all)
		if last != nil && maps.EqualFunc(last, next, maps.Equal[map[string]string, map[string]string]) {
			continue
		}
		if err := publish(file, next); err != nil {
			log.Printf("publish failed: %v", err)
			continue
		}
		last = next
	}
}
