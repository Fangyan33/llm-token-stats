package observation

import (
	"bytes"
	"context"
	"errors"
	pb "github.com/Fangyan33/llm-token-stats/gen/observation/v1"
	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/internal/health"
	"github.com/Fangyan33/llm-token-stats/internal/identitylookup"
	quota "github.com/Fangyan33/llm-token-stats/internal/tokenquota"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	"testing"
	"time"
)

type serviceFunc func(context.Context, identitylookup.ServiceLookupRequest) (identitylookup.ServiceIdentity, error)

func (f serviceFunc) Resolve(c context.Context, r identitylookup.ServiceLookupRequest) (identitylookup.ServiceIdentity, error) {
	return f(c, r)
}

func TestIndependentQueriesShareDeadline(t *testing.T) {
	s := &Server{Cfg: config.Observer{ServiceLookup: config.Lookup{URI: "http://service.test"}, CustomerLookup: config.Lookup{URI: "http://customer.test"}, ClusterName: "cluster", DeploymentEnvironment: "stg"}, Health: &health.State{}}
	s.ServiceResolver = serviceFunc(func(ctx context.Context, _ identitylookup.ServiceLookupRequest) (identitylookup.ServiceIdentity, error) {
		<-ctx.Done()
		return identitylookup.ServiceIdentity{}, ctx.Err()
	})
	s.CustomerResolver = customerFake{}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	e := s.resolve(ctx, &pb.Start{RequestAuthority: "model.example.com", ApiKey: []byte("synthetic-private")})
	if e.MappingStatus != "lookup_timeout" || e.CustomerMappingStatus != "mapped" || e.CustomerName == nil || e.IdentityStatus != "known" {
		t.Fatal("failed service erased independently resolved customer")
	}
}

type customerFunc func(context.Context, []byte) (identitylookup.CustomerIdentity, error)

func (f customerFunc) Resolve(c context.Context, b []byte) (identitylookup.CustomerIdentity, error) {
	return f(c, b)
}

func TestIdentityLookupSnapshotsAndCredentialLifetime(t *testing.T) {
	for _, mode := range []string{"unimplemented", "mapped", "service_failure", "customer_failure", "invalid_host", "invalid_key", "partial_service", "partial_customer"} {
		t.Run(mode, func(t *testing.T) {
			s := &Server{Cfg: config.Observer{ServiceLookup: config.Lookup{URI: "http://service.test"}, CustomerLookup: config.Lookup{URI: "http://customer.test"}, ClusterName: "cluster-a", DeploymentEnvironment: "stg"}, Health: &health.State{}}
			st := &pb.Start{RequestAuthority: "MODEL.Example.invalid:443", ApiKey: []byte("synthetic-sentinel-key")}
			var borrowed []byte
			serviceCalls, customerCalls := 0, 0
			if mode != "unimplemented" {
				s.ServiceResolver = serviceFunc(func(_ context.Context, r identitylookup.ServiceLookupRequest) (identitylookup.ServiceIdentity, error) {
					serviceCalls++
					if r.RequestHost != "model.example.invalid" || r.ClusterName != "cluster-a" || r.DeploymentEnvironment != "stg" {
						t.Fatal("lookup context changed")
					}
					if mode == "service_failure" {
						return identitylookup.ServiceIdentity{}, errors.New("private response that must not be logged")
					}
					if mode == "partial_service" {
						return identitylookup.ServiceIdentity{ServiceID: "service-a"}, nil
					}
					return identitylookup.ServiceIdentity{ServiceID: "service-a", ProviderID: "provider-a", ServiceName: "服务 A", ProviderName: "供应商 A"}, nil
				})
				s.CustomerResolver = customerFunc(func(_ context.Context, key []byte) (identitylookup.CustomerIdentity, error) {
					customerCalls++
					borrowed = key
					if !bytes.Equal(key, []byte("synthetic-sentinel-key")) {
						t.Fatal("wrong credential input")
					}
					if mode == "customer_failure" {
						return identitylookup.CustomerIdentity{}, context.DeadlineExceeded
					}
					if mode == "partial_customer" {
						return identitylookup.CustomerIdentity{APIKeyID: "key-a"}, nil
					}
					return identitylookup.CustomerIdentity{APIKeyID: "key-a", CustomerID: "customer-a", CustomerName: "客户 A"}, nil
				})
			}
			if mode == "invalid_host" {
				st.RequestAuthority = "127.0.0.1"
			}
			if mode == "invalid_key" {
				st.ApiKey = []byte("bad credential")
			}
			e := s.resolve(context.Background(), st)
			if st.ApiKey != nil || st.RequestAuthority != "" || bytes.Count(borrowed, []byte{0}) != len(borrowed) {
				t.Fatal("temporary credential retained")
			}
			b, _ := events.Canonical(&e)
			if bytes.Contains(b, []byte("sentinel")) || bytes.Contains(b, []byte(`"api_key"`)) {
				t.Fatal("credential persisted")
			}
			const digest = "1aa374ac18d36c5ca545318b4bc3e355403daa1eb2025f3caa4163affc36f86c"
			if mode == "invalid_key" {
				if e.ApiKeyID != nil {
					t.Fatal("invalid credential hashed")
				}
			} else if e.ApiKeyID == nil || *e.ApiKeyID != digest {
				t.Fatal("missing or wrong credential digest")
			}
			if mode == "unimplemented" {
				if e.MappingStatus != "lookup_not_implemented" || e.CustomerMappingStatus != "lookup_not_implemented" || e.ServiceID != nil || e.ProviderID != nil || e.CustomerID != nil {
					t.Fatal("stub manufactured identity")
				}
				return
			}
			if (serviceCalls == 0) != (mode == "invalid_host") || (customerCalls == 0) != (mode == "invalid_key") {
				t.Fatal("invalid input queried")
			}
			if (e.ServiceID != nil) != (mode != "invalid_host" && mode != "service_failure" && mode != "partial_service") {
				t.Fatal("service failure isolation")
			}
			if (e.IdentityStatus == "known") != (mode != "invalid_key" && mode != "customer_failure" && mode != "partial_customer") {
				t.Fatal("customer failure isolation")
			}
			if mode == "mapped" && (e.MappingVersion == nil || e.CustomerMappingVersion == nil || *e.CustomerMappingVersion != events.Tuple([]any{1, "cluster-a", "stg", digest, "customer-a"}) || len(*e.MappingVersion) != 64) {
				t.Fatal("missing result version")
			}
		})
	}
}

func TestIdentitySourcesAndQuotaSnapshot(t *testing.T) {
	for _, tc := range []struct{ mode, service, customer string }{
		{"local", "ai/pool", "auth-customer"}, {"service", "服务", "auth-customer"},
		{"customer", "ai/pool", "客户"}, {"both", "服务", "客户"}, {"failed", "", ""},
		{"istio", "ai/pool", ""}, {"missing", "", ""},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			s := lookupServer(&sink{})
			s.QuotaQueue = make(chan quota.Submission, 1)
			st := lookupStart()
			st.UpstreamCluster = events.Ptr("outbound|8080||pool.ai.svc.cluster.local")
			st.QuotaIdentity = &pb.QuotaIdentity{ApiKeyHash: credentials.HashAPIKey(st.ApiKey), UserId: "alice"}
			st.PoolServiceId, st.PoolProviderId, st.PoolProviderName = "svc", "provider", "platform"
			st.AuthCustomerId, st.AuthCustomerName = "cid", "auth-customer"
			if tc.mode != "service" && tc.mode != "both" && tc.mode != "failed" {
				s.Cfg.ServiceLookup.URI = ""
			}
			if tc.mode != "customer" && tc.mode != "both" && tc.mode != "failed" {
				s.Cfg.CustomerLookup.URI = ""
			}
			switch tc.mode {
			case "failed":
				s.ServiceResolver = nil
				s.CustomerResolver = nil
			case "missing":
				st.UpstreamCluster = nil
				fallthrough
			case "istio":
				st.PoolServiceId, st.PoolProviderId, st.PoolProviderName = "", "", ""
				st.AuthCustomerId, st.AuthCustomerName = "", ""
			}
			o, err := s.start(context.Background(), 1, &pb.ObservationFrame{SchemaVersion: 1, FrameSeq: 1, Payload: &pb.ObservationFrame_Start{Start: st}})
			if err != nil {
				t.Fatal(err)
			}
			awaitLookup(t, o.pollLookup)
			e := o.e
			check := func(v *string, want string) {
				t.Helper()
				if (v == nil) != (want == "") || v != nil && *v != want {
					t.Fatalf("wrong snapshot value, want %q", want)
				}
			}
			check(e.ServiceName, tc.service)
			check(e.CustomerName, tc.customer)
			if tc.service == "服务" {
				check(e.ServiceID, "a")
				check(e.ProviderID, "p")
				check(e.ProviderName, "供应商")
			} else if tc.service != "" && tc.mode != "istio" {
				check(e.ServiceID, "svc")
				check(e.ProviderID, "provider")
				check(e.ProviderName, "platform")
			} else {
				check(e.ServiceID, "")
				check(e.ProviderID, "")
				check(e.ProviderName, "")
			}
			if tc.service == "" && o.quotaIdentity != nil || tc.service != "" && (o.quotaIdentity == nil || o.quotaIdentity.Service != tc.service) {
				t.Fatal("quota does not match frozen service")
			}
			raw, err := events.Canonical(e)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = events.Decode(raw, []byte(e.ObservationID), time.Time{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestClusterNameWithoutQuotaOrCredentials(t *testing.T) {
	s := lookupServer(&sink{})
	s.Cfg.ServiceLookup.URI = ""
	s.QuotaClusterDomain = "internal.test"
	e := s.resolve(context.Background(), &pb.Start{UpstreamCluster: events.Ptr("outbound|8000|v2|model.ai.svc.internal.test")})
	if e.ServiceName == nil || *e.ServiceName != "ai/model" || e.ServiceID != nil || e.CustomerID != nil {
		t.Fatal("missing cluster attribution")
	}
}
