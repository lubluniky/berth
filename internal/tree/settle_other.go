//go:build !linux

package tree

import "os"

func settle([]*os.File) {}

func forget(*os.File) {}
