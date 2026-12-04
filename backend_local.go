//go:build !kafka

package main

func chooseBackend() (Backend, error) { return localBackend(), nil }
