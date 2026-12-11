package models

import "github.com/Fangyan33/llm-token-stats/pkg/upstreamservice"

func ValidateService(service string, port int) error {
	return upstreamservice.ValidateService(service, port)
}

func ValidClusterDomain(domain string) bool {
	return upstreamservice.ValidClusterDomain(domain)
}

func ParseUpstreamCluster(cluster, domain string) (string, int, bool) {
	return upstreamservice.ParseUpstreamCluster(cluster, domain)
}
