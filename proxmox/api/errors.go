/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package api

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

// Error is a sentinel error type for API errors.
type Error string

func (err Error) Error() string {
	return string(err)
}

// ErrNoDataObjectInResponse is returned when the server does not include a data object in the response.
const ErrNoDataObjectInResponse Error = "the server did not include a data object in the response"

// ErrResourceDoesNotExist is returned when the requested resource does not exist.
const ErrResourceDoesNotExist Error = "the requested resource does not exist"

// ErrResourceAlreadyExists is returned when attempting to create a resource that already exists.
const ErrResourceAlreadyExists Error = "the requested resource already exists"

// HTTPError is a generic error type for HTTP errors.
type HTTPError struct {
	Code    int
	Message string
}

func (err HTTPError) Error() string {
	return fmt.Sprintf("received an HTTP %d response - Reason: %s", err.Code, err.Message)
}

// GotNoAnswer reports whether a request got no answer from a PVE node: no HTTP response at all (a failed
// lookup, a refused or reset connection), or a proxy's answer that it could not reach the node. pveproxy answers
// 595, 596 or 597 when its own connection to the node's daemon fails, and a proxy in front of PVE 502, 503 or 504.
// The node may still have run the request.
func GotNoAnswer(err error) bool {
	if _, ok := errors.AsType[*url.Error](err); ok {
		return true
	}

	if target, ok := errors.AsType[*HTTPError](err); ok {
		return isNoAnswerStatus(target.Code)
	}

	return false
}

func isNoAnswerStatus(code int) bool {
	switch code {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout, 595, 596, 597:
		return true
	}

	return false
}
