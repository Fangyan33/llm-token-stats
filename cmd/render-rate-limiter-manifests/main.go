// render-manifests 只生成发布副本，不修改仓库中的原始清单。
package main

import (
	"bytes"
	"crypto/sha256"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

var filenames = map[string]string{
	"counter-service-deployment.yaml": "rate-limiter-counter-service-deployment.yaml",
	"redis.yaml":                      "rate-limiter-redis.yaml",
	"ai-gateway.yaml":                 "rate-limiter-ai-gateway.yaml",
	"rate-limiter-envoyfilter.yaml":   "rate-limiter-plugin-envoyfilter.yaml",
	"rate-limiter-plugin-config.yaml": "rate-limiter-plugin-config.yaml",
}

func field(node *yaml.Node, key string) *yaml.Node {
	if node == nil || node.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i < len(node.Content); i += 2 {
		if node.Content[i].Value == key {
			return node.Content[i+1]
		}
	}
	return nil
}

func set(node *yaml.Node, key, value string) {
	if existing := field(node, key); existing != nil {
		existing.Value = value
		return
	}
	node.Content = append(node.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key},
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value})
}

func rename(node *yaml.Node, namespace, image string, legacy bool) {
	if node.Kind == yaml.MappingNode {
		for i := 0; i < len(node.Content); i += 2 {
			key, value := node.Content[i].Value, node.Content[i+1]
			// 调度标签属于已有基础设施，第三方镜像和 Istio 标准配置键保持原值。
			if key == "nodeSelector" || key == "tolerations" {
				continue
			}
			if key == "image" {
				if value.Value == "counter-service:latest" {
					value.Value = image
				}
				continue
			}
			rename(value, namespace, image, legacy)
		}
		return
	}
	if node.Kind != yaml.ScalarNode {
		for _, child := range node.Content {
			rename(child, namespace, image, legacy)
		}
		return
	}

	names := map[string]string{
		"counter-service":      "rate-limiter-counter-service",
		"redis-deployment":     "rate-limiter-redis",
		"redis-service":        "rate-limiter-redis",
		"redis":                "rate-limiter-redis",
		"redis-secret":         "rate-limiter-redis-secret",
		"redis-pvc":            "rate-limiter-redis-pvc",
		"redis-data":           "rate-limiter-redis-data",
		"ai-gateway":           "rate-limiter-ai-gateway",
		"istio-ingressgateway": "rate-limiter-ai-gateway",
		"rate-limiter":         "rate-limiter-plugin",
		"ai-gateway-ns":        namespace,
	}
	if name, ok := names[node.Value]; ok && !legacy {
		node.Value = name
		return
	}
	if legacy {
		node.Value = strings.NewReplacer(
			"counter-service.default.svc.cluster.local", "counter-service."+namespace+".svc.cluster.local",
			"rate-limiter.wasm", "rate-limiter-plugin.wasm",
		).Replace(node.Value)
		return
	}
	node.Value = strings.NewReplacer(
		"counter-service.default.svc.cluster.local", "rate-limiter-counter-service."+namespace+".svc.cluster.local",
		"rate-limiter.wasm", "rate-limiter-plugin.wasm",
		"cluster: counter-service", "cluster: rate-limiter-counter-service",
		"redis-service:6379", "rate-limiter-redis:6379",
	).Replace(node.Value)
}

type renderOptions struct {
	rejectionCluster string
	gatewayNamespace string
	gatewayLabels    labelsFlag
	legacy           bool
	wasm             string
}

func render(data []byte, namespace, image, digest string, options renderOptions) ([]byte, error) {
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	var output bytes.Buffer
	encoder := yaml.NewEncoder(&output)
	encoder.SetIndent(2)
	for {
		var document yaml.Node
		if err := decoder.Decode(&document); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		if len(document.Content) == 0 {
			continue
		}
		root := document.Content[0]
		metadata := field(root, "metadata")
		rename(root, namespace, image, options.legacy)
		if metadata != nil {
			set(metadata, "namespace", namespace)
			switch field(root, "kind").Value {
			case "IstioOperator":
				if !options.legacy {
					gateways := field(field(field(root, "spec"), "components"), "ingressGateways")
					for _, gateway := range gateways.Content {
						set(field(gateway, "label"), "app", "rate-limiter-ai-gateway")
					}
				}
			case "EnvoyFilter":
				if cluster := options.rejectionCluster; cluster != "" {
					if !regexp.MustCompile(`^[a-zA-Z0-9_.|-]{1,512}$`).MatchString(cluster) {
						return nil, fmt.Errorf("invalid rejection observer cluster")
					}
					spec := field(root, "spec")
					set(spec, "priority", "-5")
					for _, patch := range field(spec, "configPatches").Content {
						if field(patch, "applyTo").Value != "EXTENSION_CONFIG" {
							continue
						}
						value := field(field(patch, "patch"), "value")
						cfg := field(field(field(value, "typed_config"), "config"), "configuration")
						data := field(cfg, "value")
						data.Value = fmt.Sprintf("rejection_observer_cluster: %q\n%s", cluster, data.Value)
					}
				}
				if options.gatewayNamespace != "" {
					set(metadata, "namespace", options.gatewayNamespace)
				}
				if len(options.gatewayLabels) > 0 {
					target := field(field(field(root, "spec"), "workloadSelector"), "labels")
					target.Content = nil
					keys := make([]string, 0, len(options.gatewayLabels))
					for key := range options.gatewayLabels {
						keys = append(keys, key)
					}
					sort.Strings(keys)
					for _, key := range keys {
						set(target, key, options.gatewayLabels[key])
					}
				}
				setDigest(root, digest)
			}
		}
		if err := encoder.Encode(&document); err != nil {
			return nil, err
		}
	}
	return output.Bytes(), encoder.Close()
}

func setDigest(node *yaml.Node, digest string) {
	if node.Kind == yaml.MappingNode {
		if value := field(node, "sha256"); value != nil {
			value.Value = digest
		}
	}
	for _, child := range node.Content {
		setDigest(child, digest)
	}
}

func generate(source, output, namespace, image string, options renderOptions) error {
	sourcePath, err := filepath.Abs(source)
	if err != nil {
		return err
	}
	outputPath, err := filepath.Abs(output)
	if err != nil {
		return err
	}
	if sourcePath == outputPath {
		return fmt.Errorf("制品目录不能是仓库根目录，避免覆盖原始文件")
	}
	if !regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`).MatchString(namespace) || len(namespace) > 63 {
		return fmt.Errorf("非法 namespace: %q", namespace)
	}
	// registry 可以包含端口，校验最后一级镜像名即可。
	last := image[strings.LastIndex(image, "/")+1:]
	repository := strings.SplitN(last, ":", 2)[0]
	if !strings.HasPrefix(repository, "llm-token-stats-") || repository == "llm-token-stats-" {
		return fmt.Errorf("自有镜像的最后一级名称必须以 llm-token-stats- 开头: %q", image)
	}
	for filename, name := range filenames {
		path := filepath.Join(source, "deploy/rate-limiter", filename)
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		digest := ""
		if filename == "rate-limiter-envoyfilter.yaml" {
			wasm := options.wasm
			if wasm == "" {
				wasm = filepath.Join(output, "rate-limiter-plugin.wasm")
			}
			binary, err := os.ReadFile(wasm)
			if err != nil {
				return err
			}
			digest = fmt.Sprintf("%x", sha256.Sum256(binary))
		}
		data, err = render(data, namespace, image, digest, options)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		dir := filepath.Join(output, "deploy/istio")
		if err := os.MkdirAll(dir, 0755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0644); err != nil {
			return err
		}
	}
	if err := os.WriteFile(filepath.Join(output, "deploy/istio/rate-limiter-namespace.yaml"),
		[]byte("apiVersion: v1\nkind: Namespace\nmetadata:\n  name: "+namespace+"\n"), 0644); err != nil {
		return err
	}
	return nil
}

type labelsFlag map[string]string

func (l labelsFlag) String() string { return fmt.Sprint(map[string]string(l)) }

func (l labelsFlag) Set(value string) error {
	key, label, ok := strings.Cut(value, "=")
	if !ok || key == "" || label == "" {
		return fmt.Errorf("网关标签必须为 KEY=VALUE: %q", value)
	}
	l[key] = label
	return nil
}

func main() {
	source := flag.String("source", ".", "仓库根目录")
	output := flag.String("output", "dist", "制品目录，需已有本次 Wasm")
	namespace := flag.String("namespace", "metering", "自有资源默认 namespace")
	image := flag.String("image", "llm-token-stats-counter-service:latest", "Counter Service 镜像")
	options := renderOptions{gatewayLabels: make(labelsFlag)}
	flag.StringVar(&options.rejectionCluster, "rejection-observer-cluster", "", "拒绝事件使用的 Observer HTTP/2 集群，启用时限流优先级改为 -5")
	flag.StringVar(&options.gatewayNamespace, "gateway-namespace", "", "目标网关命名空间")
	flag.Var(options.gatewayLabels, "gateway-label", "目标网关 selector，格式 KEY=VALUE，可重复")
	flag.BoolVar(&options.legacy, "legacy-source-names", false, "沿用旧源码模板的对象名称")
	flag.StringVar(&options.wasm, "wasm", "", "限流 Wasm 路径，默认取制品目录")
	flag.Parse()
	if err := generate(*source, *output, *namespace, *image, options); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
