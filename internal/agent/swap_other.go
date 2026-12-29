//go:build !linux

package agent

import "errors"

func tryHandover(string, []byte) error { return errors.New("only on Linux") }

func (a *Agent) replace(string) error { return errors.New("only on Linux") }
