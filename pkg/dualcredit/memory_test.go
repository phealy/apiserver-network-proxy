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
	"path"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"
)

func TestCgroupMemoryLimit(t *testing.T) {
	const mount = "31 29 0:27 / /sys/fs/cgroup ro shared:1 - cgroup2 cgroup rw\n"
	const subtree = `31 29 0:27 /pod\040one /cg\040mount ro - cgroup2 cgroup rw`
	const fallback = 128 << 20
	for _, tc := range []struct {
		name, group, mounts string
		limits              map[string]string
		want                uint64
	}{
		{"container root", "0::/\n", mount, map[string]string{"sys/fs/cgroup": "2147483648\n"}, 2 << 30},
		{"lower leaf", "0::/pod/server", mount, map[string]string{
			"sys/fs/cgroup/pod": "2147483648", "sys/fs/cgroup/pod/server": "1073741824",
		}, 1 << 30},
		{"lower parent", "0::/pod/server", mount, map[string]string{
			"sys/fs/cgroup/pod": "1073741824", "sys/fs/cgroup/pod/server": "2147483648",
		}, 1 << 30},
		{"unlimited leaf", "1:cpu:/other\n0::/pod one/agent\n", subtree, map[string]string{
			"cg mount": "536870912", "cg mount/agent": "max\n", ".": "1048576",
		}, 512 << 20},
		{"subtree root", "0::/pod one", subtree, map[string]string{"cg mount": "536870912"}, 512 << 20},
		{"unrelated subtree", "0::/pod onetwo", subtree, map[string]string{"cg mount": "536870912"}, fallback},
		{"unlimited", "0::/pod", mount, map[string]string{"sys/fs/cgroup/pod": "max"}, fallback},
		{"v1", "4:memory:/pod", mount, map[string]string{"sys/fs/cgroup/pod": "1073741824"}, fallback},
		{"missing files", "", "", nil, fallback},
		{"missing limit", "0::/pod", mount, nil, fallback},
		{"malformed limit", "0::/", mount, map[string]string{"sys/fs/cgroup": "2Gi"}, fallback},
		{"malformed group", "0::/../pod", mount, map[string]string{"sys/fs/cgroup": "1073741824"}, fallback},
		{"malformed mount", "0::/", "bad - cgroup2 cgroup rw", nil, fallback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := fstest.MapFS{}
			if tc.group != "" {
				root["proc/self/cgroup"] = &fstest.MapFile{Data: []byte(tc.group)}
				root["proc/self/mountinfo"] = &fstest.MapFile{Data: []byte(tc.mounts)}
			}
			for dir, raw := range tc.limits {
				root[path.Join(dir, "memory.max")] = &fstest.MapFile{Data: []byte(raw)}
			}
			t.Setenv(memoryEnv, "134217728")
			o := newOptions(root)
			require.NoError(t, o.Validate())
			b := o.Budget()
			require.Equal(t, tc.want/4, (b.windowLimit+b.sharedLimit)*Chunk)
		})
	}
}

func TestCgroupLimitIgnoresInvalidFallback(t *testing.T) {
	t.Setenv(memoryEnv, "invalid")
	root := fstest.MapFS{
		"proc/self/cgroup":    {Data: []byte("0::/")},
		"proc/self/mountinfo": {Data: []byte("31 29 0:27 / /cg ro - cgroup2 cgroup rw")},
		"cg/memory.max":       {Data: []byte("2147483648")},
	}
	limit, err := memoryLimit(root)
	require.NoError(t, err)
	require.EqualValues(t, 2<<30, limit)
	root["cg/memory.max"].Data = []byte("0")
	_, err = memoryLimit(root)
	require.ErrorContains(t, err, "memory.max")
}
