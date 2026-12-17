package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"
)

const credentials = "/var/run/secrets/kubernetes.io/serviceaccount/"

type client struct {
	base  string
	http  *http.Client
	token string
}

func newClient() client {
	roots := x509.NewCertPool()
	ca, err := os.ReadFile(credentials + "ca.crt")
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		log.Fatal("missing Kubernetes CA")
	}
	host := net.JoinHostPort(os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT"))
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}, ResponseHeaderTimeout: 10 * time.Second}
	return client{"https://" + host, &http.Client{Transport: transport}, credentials + "token"}
}

type resource struct {
	Metadata struct {
		Name, ResourceVersion string
		DeletionTimestamp     *string
		Labels                map[string]string
	}
	Data   map[string]string
	Status struct {
		PodIP      string
		Conditions []struct{ Type, Status string }
	}
}

func (r resource) pod() pod {
	p := pod{name: r.Metadata.Name, labels: r.Metadata.Labels}
	for _, cond := range r.Status.Conditions {
		if cond.Type == "Ready" && cond.Status == "True" && r.Metadata.DeletionTimestamp == nil {
			p.ip, _ = netip.ParseAddr(r.Status.PodIP)
		}
	}
	return p
}

type update struct {
	kind, raw string
	reset     map[string]pod
	p         pod
}

func (c client) get(ctx context.Context, endpoint string) (io.ReadCloser, error) {
	token, err := os.ReadFile(c.token)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 {
		resp.Body.Close()
		return nil, fmt.Errorf("Kubernetes HTTP %d", resp.StatusCode)
	}
	return resp.Body, nil
}

// Relist on disconnect, including expired resource versions. Never clear a
// previous snapshot until the entire replacement list has been decoded.
func (c client) watch(ns, kind, name string, out chan<- update) {
	for {
		err := c.sync(ns, kind, name, out)
		if err != nil && err != io.EOF {
			log.Printf("%s watch failed: %v", kind, err)
		}
		time.Sleep(2 * time.Second)
	}
}

func (c client) sync(ns, kind, name string, out chan<- update) error {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	path := "/api/v1/namespaces/" + ns + "/" + kind + "?"
	q := url.Values{}
	if name != "" {
		q.Set("fieldSelector", "metadata.name="+name)
	}
	listCtx, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	body, err := c.get(listCtx, path+q.Encode())
	if err != nil {
		return err
	}
	var list struct {
		Metadata struct{ ResourceVersion string }
		Items    []resource
	}
	err = json.NewDecoder(body).Decode(&list)
	body.Close()
	if err != nil {
		return err
	}
	if list.Metadata.ResourceVersion == "" {
		return fmt.Errorf("missing list version")
	}
	event := update{kind: kind, reset: map[string]pod{}}
	for _, item := range list.Items {
		if kind == "pods" {
			p := item.pod()
			if p.ip.IsValid() {
				event.reset[p.name] = p
			}
		} else {
			event.raw = item.Data["upstreams.yaml"]
		}
	}
	out <- event
	q.Set("resourceVersion", list.Metadata.ResourceVersion)
	q.Set("watch", "true")
	q.Set("timeoutSeconds", "300")
	stream, err := c.get(ctx, path+q.Encode())
	if err != nil {
		return err
	}
	defer stream.Close()
	decoder := json.NewDecoder(stream)
	for {
		var change struct {
			Type   string
			Object resource
		}
		if err := decoder.Decode(&change); err != nil {
			return err
		}
		item := change.Object
		switch change.Type {
		case "ADDED", "MODIFIED":
			out <- update{kind: kind, raw: item.Data["upstreams.yaml"], p: item.pod()}
		case "DELETED":
			out <- update{kind: kind, p: pod{name: item.Metadata.Name}}
		default:
			return fmt.Errorf("watch interrupted")
		}
	}
}
