// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// liveforkrunsc stands in for runsc in a gVisor release tarball built from
// TimeTravelContainer, which ships its runsc as a subcommand of ttcd: it runs
// the ttcd beside it as `ttcd runsc <args>`.
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func main() {
	self, err := os.Executable()
	if err != nil {
		fmt.Fprintln(os.Stderr, "runsc:", err)
		os.Exit(1)
	}
	ttcd := filepath.Join(filepath.Dir(self), "ttcd")
	args := append([]string{"ttcd", "runsc"}, os.Args[1:]...)
	if err := syscall.Exec(ttcd, args, os.Environ()); err != nil {
		fmt.Fprintf(os.Stderr, "runsc: exec %s: %v\n", ttcd, err)
		os.Exit(1)
	}
}
