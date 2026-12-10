package main

import (
	"github.com/Fangyan33/llm-token-stats/plugins/rate-limiter/internal/plugin"

	proxywasm "github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm"
)

func main() {
	proxywasm.SetVMContext(plugin.NewVMContext())
}
