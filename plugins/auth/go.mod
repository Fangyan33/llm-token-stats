module github.com/Fangyan33/llm-token-stats/plugins/auth

go 1.25.0

require (
	github.com/Fangyan33/llm-token-stats v0.0.0
	github.com/tetratelabs/proxy-wasm-go-sdk v0.24.0
)

require github.com/tetratelabs/wazero v1.7.2 // indirect

replace github.com/Fangyan33/llm-token-stats => ../..

replace github.com/tetratelabs/proxy-wasm-go-sdk => ../../third_party/proxy-wasm-go-sdk
