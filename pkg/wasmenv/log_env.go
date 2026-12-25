//go:build !tinygo

package wasmenv

import "os"

func Lookup(key string) (string, bool) { return os.Getenv(key), true }
