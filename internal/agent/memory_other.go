//go:build !linux

package agent

func (*Agent) watchMemoryLocked(*boxState) {}

type memoryEvents struct{}
