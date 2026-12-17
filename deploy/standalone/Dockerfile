FROM envoyproxy/envoy:distroless-v1.40.2
COPY --chmod=0555 gateway-observer-v1.wasm rate-limiter-plugin.wasm auth-plugin.wasm /opt/wasm/
COPY --chmod=0555 discovery /usr/local/bin/discovery
