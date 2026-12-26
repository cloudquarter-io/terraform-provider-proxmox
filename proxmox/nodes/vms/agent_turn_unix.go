//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package vms

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"syscall"
)

// lockTurn takes the lock on a turn's file if no process holds it, and tells whether it did. The lock ends with the
// file's close, and with the process.
func lockTurn(file *os.File) (bool, error) {
	err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("flock: %w", err)
	}

	return true, nil
}

// ownAgentStateDir makes dir if it is not there, and fails unless it is this user's alone: a directory and no link,
// owned by the user, that no one else can read or write. Another user's directory could hold a turn for ever, or
// point a file's name at a file of this user.
func ownAgentStateDir(dir string) error {
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("making %s: %w", dir, err)
	}

	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("reading %s: %w", dir, err)
	}

	stat, ok := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || !ok || int(stat.Uid) != os.Geteuid() || info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("%s is not a directory of this user alone", dir)
	}

	return nil
}
