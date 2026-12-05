//go:build linux

// Package sysx holds the Linux process, credential and descriptor helpers
// the launcher needs.
package sysx

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"

	"golang.org/x/sys/unix"
)

// ProcInfo is the part of /proc/<pid>/stat the launcher uses.
type ProcInfo struct {
	PID   int
	PPID  int
	State byte
	// Start is the start time in clock ticks since boot. With the PID it
	// names one process: a reused PID has a different start time.
	Start uint64
	Comm  string
}

// Live reports whether any thread of the process can still run. /proc
// shows the thread-group leader's own state, and a leader that has exited
// reads as a zombie while its other threads keep running or are still
// exiting (a program can end its main thread and carry on). Such a process
// counts as live until every other thread is released.
func (p ProcInfo) Live() bool {
	switch p.State {
	case 'X', 'x':
		return false
	case 'Z':
		return otherThreads(p.PID)
	}
	return true
}

// otherThreads reports whether pid's thread group still counts a thread
// besides the leader, from the Threads line of /proc/<pid>/status. The count
// includes threads that are exiting but not yet released, and gVisor reports
// it even where it hides /proc/<pid>/task of a zombie leader. A read failure
// other than the process being gone counts as yes.
func otherThreads(pid int) bool {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/status")
	if err != nil {
		return !errors.Is(err, os.ErrNotExist) && !errors.Is(err, unix.ESRCH)
	}
	for _, line := range bytes.Split(b, []byte("\n")) {
		if v, ok := bytes.CutPrefix(line, []byte("Threads:")); ok {
			n, err := strconv.Atoi(string(bytes.TrimSpace(v)))
			return err != nil || n > 1
		}
	}
	return true
}

// ReadStat reads /proc/<pid>/stat. A missing process gives an error that
// matches os.ErrNotExist.
func ReadStat(pid int) (ProcInfo, error) {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		if errors.Is(err, unix.ESRCH) {
			return ProcInfo{}, fmt.Errorf("%w: pid %d", os.ErrNotExist, pid)
		}
		return ProcInfo{}, err
	}
	return parseStat(pid, b)
}

func parseStat(pid int, b []byte) (ProcInfo, error) {
	// The name is in parentheses and may itself contain ')' and spaces, so
	// the fields after it are counted from the last ')'.
	open := bytes.IndexByte(b, '(')
	end := bytes.LastIndexByte(b, ')')
	if open < 0 || end < open || end+2 >= len(b) {
		return ProcInfo{}, fmt.Errorf("malformed stat for pid %d", pid)
	}
	f := bytes.Fields(b[end+2:])
	// f[0] is field 3 (state), f[1] field 4 (ppid), f[19] field 22
	// (starttime).
	if len(f) < 20 || len(f[0]) != 1 {
		return ProcInfo{}, fmt.Errorf("short stat for pid %d", pid)
	}
	ppid, err := strconv.Atoi(string(f[1]))
	if err != nil {
		return ProcInfo{}, fmt.Errorf("bad ppid for pid %d", pid)
	}
	start, err := strconv.ParseUint(string(f[19]), 10, 64)
	if err != nil {
		return ProcInfo{}, fmt.Errorf("bad starttime for pid %d", pid)
	}
	return ProcInfo{PID: pid, PPID: ppid, State: f[0][0], Start: start, Comm: string(b[open+1 : end])}, nil
}

// Scan reads every process visible in /proc. Processes that exit during the
// scan are skipped. Any other error means the scan is incomplete.
func Scan() (map[int]ProcInfo, error) {
	d, err := os.Open("/proc")
	if err != nil {
		return nil, err
	}
	defer d.Close()
	names, err := d.Readdirnames(-1)
	if err != nil {
		return nil, err
	}
	out := make(map[int]ProcInfo, len(names))
	for _, n := range names {
		pid, err := strconv.Atoi(n)
		if err != nil || pid <= 0 {
			continue
		}
		p, err := ReadStat(pid)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		out[pid] = p
	}
	return out, nil
}

// Descendants returns the processes in all whose parent chain reaches root,
// in breadth-first order. root itself is excluded.
func Descendants(all map[int]ProcInfo, root int) []ProcInfo {
	children := make(map[int][]int, len(all))
	for pid, p := range all {
		if pid != root {
			children[p.PPID] = append(children[p.PPID], pid)
		}
	}
	var out []ProcInfo
	queue := []int{root}
	seen := map[int]bool{root: true}
	for len(queue) > 0 {
		pid := queue[0]
		queue = queue[1:]
		kids := children[pid]
		slices.Sort(kids)
		for _, c := range kids {
			if !seen[c] {
				seen[c] = true
				out = append(out, all[c])
				queue = append(queue, c)
			}
		}
	}
	return out
}

// ChainReaches reports whether p's current parent chain, read afresh, still
// leads to root and p still has the same start time.
func ChainReaches(p ProcInfo, root int) bool {
	cur, err := ReadStat(p.PID)
	if err != nil || cur.Start != p.Start {
		return false
	}
	for depth := 0; depth < 1<<16; depth++ {
		if cur.PPID == root {
			return true
		}
		if cur.PPID <= 1 {
			return false
		}
		if cur, err = ReadStat(cur.PPID); err != nil {
			return false
		}
	}
	return false
}

// Gone reports whether p has exited and been reaped, or its PID now names a
// different process. A read error other than absence is not proof.
func Gone(p ProcInfo) bool {
	cur, err := ReadStat(p.PID)
	if err != nil {
		return errors.Is(err, os.ErrNotExist)
	}
	return cur.Start != p.Start
}

// PidfdSupported reports whether pidfd_open and pidfd_send_signal work.
func PidfdSupported() bool {
	fd, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		return false
	}
	defer unix.Close(fd)
	// Signal 0 checks permission and existence without sending.
	return unix.PidfdSendSignal(fd, 0, nil, 0) == nil
}
