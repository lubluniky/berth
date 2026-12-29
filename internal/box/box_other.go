//go:build !linux

package box

import (
	"fmt"
	"os"
)

const (
	UID  = 1000
	Home = "/home/berth"
	Work = "/work"
)

func Main(args []string) int {
	fmt.Fprintln(os.Stderr, "berth: this helper only runs inside a task container")
	return 125
}
