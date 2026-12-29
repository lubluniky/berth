//go:build !linux

package main

func serverMain(string, []string) (bool, error) { return false, nil }
