package meta

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// ProcessAlive reports whether a pid on this host still belongs to a process
// running this same program.
//
// The program's name is checked and not merely the pid, because pids are reused
// and the one a lease or a session record remembers may belong to something else entirely by now.
// Comparing against this process's own name is what makes that check possible
// without storing anything extra: the holder of a lease runs the same binary as
// whoever is asking about it, an upgrade included, since a release does not
// rename cline.
//
// Being wrong in the safe direction means deciding a process is alive when it is
// not, which costs the wait this exists to avoid. The unsafe direction, calling
// a running daemon dead and taking its lease, needs a pid whose program has a
// different name, and a pid that still exists under this program's name is this
// program.
func ProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	if data, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid)); err == nil {
		// argv is NUL separated; the first entry is the program.
		argv0, _, _ := strings.Cut(string(data), "\x00")
		if argv0 == "" {
			// A zombie has no command line: it has exited and runs nothing,
			// and only its parent has not collected it yet. That is the state
			// a process killed -9 a moment ago is in, which is exactly when
			// its successor starts. Anything else with no command line, a
			// kernel thread on a reused pid, stays alive, the safe direction.
			return !Zombie(pid)
		}
		return filepath.Base(argv0) == filepath.Base(os.Args[0])
	}
	// No /proc, so the question is only whether the pid exists at all. EPERM
	// means it does and belongs to somebody else, which is still alive.
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	err = p.Signal(syscall.Signal(0))
	return err == nil || errors.Is(err, os.ErrPermission)
}

// Zombie reports whether a pid on this host has exited and is waiting to be
// collected by its parent. The state is the field after the command name in
// /proc/PID/stat, and the name is in parentheses and may hold spaces, so it is
// read from after the last one.
func Zombie(pid int) bool {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	s := string(data)
	i := strings.LastIndexByte(s, ')')
	if i < 0 || i+2 >= len(s) {
		return false
	}
	return s[i+2] == 'Z'
}
