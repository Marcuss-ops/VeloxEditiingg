// Package netsecurity preserves the DataServer import boundary while delegating
// address classification to the shared policy used by every Go module.
package netsecurity

import (
	"net"

	sharednetsecurity "velox-shared/netsecurity"
)

// DisallowedIP reports whether ip is not a public fetch target.
func DisallowedIP(ip net.IP) bool { return sharednetsecurity.DisallowedIP(ip) }
