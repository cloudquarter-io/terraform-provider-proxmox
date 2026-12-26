//go:build !(linux || darwin || freebsd || netbsd || openbsd || dragonfly)

/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package vms

import (
	"errors"
	"os"
)

// lockTurn has no lock to take where the system has no flock.
func lockTurn(*os.File) (bool, error) {
	return false, errors.ErrUnsupported
}

// ownAgentStateDir has no directory to give where the system has no flock: the agents are asked without a turn.
func ownAgentStateDir(string) error {
	return errors.ErrUnsupported
}
