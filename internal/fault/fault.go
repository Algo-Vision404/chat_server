//go:build !faultinject

// Package fault provides named failure points for crash-injection tests.
// In normal builds every point is a no-op; the faultinject build tag swaps
// in an implementation that can return errors or kill the process.
package fault

import "errors"

// Enabled reports whether failure points are compiled in.
const Enabled = false

// ErrInjected is returned by a failure point configured to fail.
var ErrInjected = errors.New("fault: injected failure")

// Hit is called at a named failure point. It always returns nil here.
func Hit(string) error { return nil }
