// Package pathsearch lists execve targets for a command name, as execvp
// does.
package pathsearch

import "strings"

// DefaultPath is used when the environment has no PATH. It matches the
// default that container runtimes give a process.
const DefaultPath = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

// Candidates returns the paths to try for cmd0, in order. A name that
// contains '/' is used as given. Otherwise each PATH entry is joined with the
// name; an empty entry means the current directory, as in execvp. An empty
// name has no candidates.
func Candidates(cmd0, path string, hasPath bool) []string {
	if cmd0 == "" {
		return nil
	}
	if strings.Contains(cmd0, "/") {
		return []string{cmd0}
	}
	if !hasPath {
		path = DefaultPath
	}
	entries := strings.Split(path, ":")
	out := make([]string, 0, len(entries))
	for _, dir := range entries {
		if dir == "" {
			out = append(out, cmd0)
			continue
		}
		out = append(out, strings.TrimSuffix(dir, "/")+"/"+cmd0)
	}
	return out
}
