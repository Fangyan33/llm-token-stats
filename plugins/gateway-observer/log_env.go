//go:build !tinygo

package main

import "os"

func hostEnvironment(key string) (string, bool) { return os.Getenv(key), true }
