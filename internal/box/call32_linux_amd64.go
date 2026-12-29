package box

// call32 makes a system call without arguments through the 32-bit entry of the kernel.
func call32(nr int64) int64
