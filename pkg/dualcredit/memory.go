/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package dualcredit

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"
)

func memoryLimit(root fs.FS) (uint64, error) {
	if root != nil {
		if limit, ok := cgroupMemoryLimit(root); ok {
			if limit < 1<<20 {
				return 0, errors.New("cgroup v2 memory.max is too small for flow control (minimum 1 MiB)")
			}
			return limit, nil
		}
	}
	raw := os.Getenv(memoryEnv)
	if raw == "" {
		return 0, nil
	}
	limit, err := strconv.ParseUint(raw, 10, 63)
	if err != nil {
		return 0, errors.New(memoryEnv + " must be a non-negative integer in bytes")
	}
	if limit != 0 && limit < 1<<20 {
		return 0, errors.New(memoryEnv + " is too small for flow control (minimum 1 MiB)")
	}
	return limit, nil
}

func cgroupMemoryLimit(root fs.FS) (uint64, bool) {
	groups, err := fs.ReadFile(root, "proc/self/cgroup")
	if err != nil {
		return 0, false
	}
	for line := range strings.SplitSeq(string(groups), "\n") {
		group, ok := strings.CutPrefix(line, "0::")
		if ok && path.IsAbs(group) && path.Clean(group) == group {
			return hierarchyLimit(root, group)
		}
	}
	return 0, false
}

func hierarchyLimit(root fs.FS, group string) (uint64, bool) {
	mounts, err := fs.ReadFile(root, "proc/self/mountinfo")
	if err != nil {
		return 0, false
	}
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	var limit uint64
	var found bool
	for line := range strings.SplitSeq(string(mounts), "\n") {
		before, _, ok := strings.Cut(line, " - cgroup2 ")
		if !ok {
			continue
		}
		fields := strings.Fields(before)
		if len(fields) < 6 {
			continue
		}
		// A cgroup2 mount can expose just a subtree of the hierarchy.
		base, mount := unescape.Replace(fields[3]), unescape.Replace(fields[4])
		if !path.IsAbs(base) || !path.IsAbs(mount) || path.Clean(mount) != mount {
			continue
		}
		rel, ok := strings.CutPrefix(group+"/", strings.TrimSuffix(base, "/")+"/")
		if !ok {
			continue
		}
		for dir := path.Join(mount, rel); ; dir = path.Dir(dir) {
			data, err := fs.ReadFile(root, strings.TrimPrefix(path.Join(dir, "memory.max"), "/"))
			if err == nil {
				// "max" is unlimited at this level, not necessarily at its parents.
				n, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
				if err == nil && (!found || n < limit) {
					limit, found = n, true
				}
			}
			if dir == mount {
				break
			}
		}
	}
	return limit, found
}
