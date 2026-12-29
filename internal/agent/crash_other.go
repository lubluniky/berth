//go:build !linux

package agent

import "errors"

func openKernelLog() (kernelLog, error) { return nil, errors.ErrUnsupported }
