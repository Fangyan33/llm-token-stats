package upstreamservice

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/Fangyan33/llm-token-stats/pkg/wasmconfig"
)

// ValidateService accepts exactly namespace/name and a Kubernetes Service port.
func ValidateService(service string, port int) error {
	parts := strings.Split(service, "/")
	if len(parts) != 2 || !validLabel(parts[0]) || !validLabel(parts[1]) {
		return fmt.Errorf("service must be a lowercase namespace/name")
	}
	if port < 1 || port > 65535 {
		return fmt.Errorf("port must be an integer between 1 and 65535")
	}
	return nil
}

// ValidQuotaService accepts a lookup display name or the historical namespace/name.
func ValidQuotaService(service string) bool {
	if strings.Contains(service, "/") {
		return ValidateService(service, 1) == nil
	}
	return len(service) <= 512 && strings.TrimSpace(service) != "" && utf8.ValidString(service) && strings.IndexFunc(service, unicode.IsControl) < 0
}

func validLabel(s string) bool {
	if len(s) == 0 || len(s) > 63 || s[0] == '-' || s[len(s)-1] == '-' {
		return false
	}
	for _, c := range s {
		if c != '-' && (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

func ValidClusterDomain(domain string) bool {
	if len(domain) == 0 || len(domain) > 253 {
		return false
	}
	for _, label := range strings.Split(domain, ".") {
		if !validLabel(label) {
			return false
		}
	}
	return true
}

// ParseUpstreamCluster only recognizes Istio's Kubernetes outbound clusters.
// Subsets share the service-port quota. No DNS or Kubernetes calls are made.
func ParseUpstreamCluster(cluster, clusterDomain string) (service string, port int, ok bool) {
	if len(cluster) == 0 || len(cluster) > 1024 || !ValidClusterDomain(clusterDomain) {
		return "", 0, false
	}
	parts := strings.Split(cluster, "|")
	if len(parts) != 4 || parts[0] != "outbound" {
		return "", 0, false
	}
	port, err := strconv.Atoi(parts[1])
	if err != nil || strconv.Itoa(port) != parts[1] {
		return "", 0, false
	}
	suffix := ".svc." + clusterDomain
	if !strings.HasSuffix(parts[3], suffix) {
		return "", 0, false
	}
	host := strings.Split(strings.TrimSuffix(parts[3], suffix), ".")
	if len(host) != 2 {
		return "", 0, false
	}
	service = host[1] + "/" + host[0]
	if ValidateService(service, port) != nil {
		return "", 0, false
	}
	return service, port, true
}

type Pool struct {
	Service      string `json:"service_name"`
	Port         int    `json:"service_port"`
	ServiceID    string `json:"service_id"`
	ProviderID   string `json:"provider_id"`
	ProviderName string `json:"provider_name"`
}

func PoolCluster(size int, read func() ([]byte, error)) string {
	_, cluster := ReadPool(size, read)
	return cluster
}

// ReadPool reads the entry service configured on a standalone Envoy VM.
func ReadPool(size int, read func() ([]byte, error)) (Pool, string) {
	if size <= 0 || size > 4096 {
		return Pool{}, ""
	}
	b, err := read()
	if err != nil {
		return Pool{}, ""
	}
	// Keep the original VM StringValue readable during upgrades.
	if strings.HasPrefix(string(b), "outbound|") {
		if _, _, ok := ParseUpstreamCluster(string(b), "cluster.local"); ok {
			return Pool{}, string(b)
		}
		return Pool{}, ""
	}
	// Envoy passes google.protobuf.Struct as binary protobuf at VM startup.
	data, err := wasmconfig.ConfigurationJSON(b)
	if err != nil {
		return Pool{}, ""
	}
	var identity Pool
	if json.Unmarshal(data, &identity) != nil || ValidateService(identity.Service, identity.Port) != nil {
		return Pool{}, ""
	}
	namespace, name, _ := strings.Cut(identity.Service, "/")
	// Counter Service and observation records share the existing wire format.
	return identity, "outbound|" + strconv.Itoa(identity.Port) + "||" + name + "." + namespace + ".svc.cluster.local"
}
