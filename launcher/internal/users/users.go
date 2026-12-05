// Package users resolves accounts from /etc/passwd and /etc/group with the
// "files" source only. NSS-only accounts are not supported.
//
// An account's group set follows Docker's "exec --user" and containerd: the
// passwd GID, every group that lists the account as a member, and the
// Pod-level groups (supplementalGroups, fsGroup) the trusted template
// declares.
package users

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"slices"
	"strconv"
)

// Account is one passwd entry.
type Account struct {
	Name  string
	UID   uint32
	GID   uint32
	Home  string
	Shell string
}

// Identity is an account with its full group set, sorted and unique.
type Identity struct {
	Account
	Groups []uint32
}

// ErrNoSuchUser means a name matched no passwd entry.
var ErrNoSuchUser = errors.New("no matching entries in passwd file")

// ErrNoUIDEntry means a numeric UID matched no passwd entry. Such users are
// not supported.
var ErrNoUIDEntry = errors.New("UID has no passwd entry")

const maxLine = 1 << 20

// Resolve looks up spec, a user name or a decimal UID. A name is tried
// first. A decimal value that matches no name is looked up as a UID. passwd
// or group may be nil when the file does not exist. extra holds the
// Pod-level group IDs added to every account.
func Resolve(spec string, passwd, group io.Reader, extra []uint32) (Identity, error) {
	var accounts []Account
	if passwd != nil {
		var err error
		if accounts, err = ParsePasswd(passwd); err != nil {
			return Identity{}, err
		}
	}
	acct, ok := findName(accounts, spec)
	if !ok {
		uid, isNum := ParseID(spec)
		if !isNum {
			return Identity{}, ErrNoSuchUser
		}
		if acct, ok = findUID(accounts, uid); !ok {
			return Identity{}, ErrNoUIDEntry
		}
	}
	groups := []uint32{acct.GID}
	if group != nil {
		more, err := memberGroups(group, acct.Name)
		if err != nil {
			return Identity{}, err
		}
		groups = append(groups, more...)
	}
	groups = append(groups, extra...)
	slices.Sort(groups)
	return Identity{Account: acct, Groups: slices.Compact(groups)}, nil
}

func findName(accounts []Account, name string) (Account, bool) {
	for _, a := range accounts {
		if a.Name == name {
			return a, true
		}
	}
	return Account{}, false
}

func findUID(accounts []Account, uid uint32) (Account, bool) {
	for _, a := range accounts {
		if a.UID == uid {
			return a, true
		}
	}
	return Account{}, false
}

// ParseID parses a decimal ID in 0..4294967294. The value 4294967295 is
// (uid_t)-1 and never a valid ID.
func ParseID(s string) (uint32, bool) {
	if s == "" {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseUint(s, 10, 32)
	if err != nil || n == 0xFFFFFFFF {
		return 0, false
	}
	return uint32(n), true
}

// ParsePasswd returns the well-formed entries of a passwd file in order.
// Comments, blank lines, NIS compatibility lines (starting with '+' or '-')
// and malformed lines are skipped, as the files NSS source does.
func ParsePasswd(r io.Reader) ([]Account, error) {
	var out []Account
	err := eachLine(r, func(line []byte) {
		f := bytes.Split(line, []byte(":"))
		if len(f) != 7 || len(f[0]) == 0 {
			return
		}
		uid, ok1 := ParseID(string(f[2]))
		gid, ok2 := ParseID(string(f[3]))
		if !ok1 || !ok2 {
			return
		}
		out = append(out, Account{
			Name: string(f[0]), UID: uid, GID: gid,
			Home: string(f[5]), Shell: string(f[6]),
		})
	})
	return out, err
}

func memberGroups(r io.Reader, name string) ([]uint32, error) {
	var out []uint32
	err := eachLine(r, func(line []byte) {
		f := bytes.Split(line, []byte(":"))
		if len(f) != 4 || len(f[0]) == 0 {
			return
		}
		gid, ok := ParseID(string(f[2]))
		if !ok || len(f[3]) == 0 {
			return
		}
		for _, m := range bytes.Split(f[3], []byte(",")) {
			if string(m) == name {
				out = append(out, gid)
				return
			}
		}
	})
	return out, err
}

func eachLine(r io.Reader, fn func([]byte)) error {
	br := bufio.NewReaderSize(r, 64<<10)
	for {
		line, err := readLine(br)
		if len(line) > 0 && line[0] != '#' && line[0] != '+' && line[0] != '-' {
			fn(line)
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// readLine returns one line without its terminator. A line longer than
// maxLine is skipped whole.
func readLine(br *bufio.Reader) ([]byte, error) {
	var buf []byte
	tooLong := false
	for {
		chunk, err := br.ReadSlice('\n')
		if !tooLong {
			if len(buf)+len(chunk) > maxLine {
				tooLong, buf = true, nil
			} else {
				buf = append(buf, chunk...)
			}
		}
		switch {
		case err == bufio.ErrBufferFull:
			continue
		case err != nil && err != io.EOF:
			return nil, err
		}
		if tooLong {
			return nil, err
		}
		buf = bytes.TrimSuffix(buf, []byte("\n"))
		return buf, err
	}
}
