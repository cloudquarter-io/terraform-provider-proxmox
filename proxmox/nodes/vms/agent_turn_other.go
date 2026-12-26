//go:build !unix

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

// lockTurn has no lock to take where the system has no flock: the agent is asked without a turn.
func lockTurn(*os.File) (bool, error) {
	return false, errors.ErrUnsupported
}
