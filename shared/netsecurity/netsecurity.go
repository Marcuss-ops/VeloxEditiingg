// Package netsecurity contains the shared IP classification used to prevent
// network fetches from reaching non-public addresses.
package netsecurity

import "net"

var disallowedNetworks = func() []*net.IPNet {
	cidrs := []string{
		"100.100.100.200/32", // Alibaba cloud metadata endpoint
		"192.0.0.0/24",       // IETF protocol assignments / benchmarking
		"198.18.0.0/15",      // benchmarking (RFC 2544)
		"100.64.0.0/10",      // RFC 6598 carrier-grade NAT
		"169.254.0.0/16",     // IPv4 link-local and cloud metadata
	}
	nets := make([]*net.IPNet, 0, len(cidrs))
	for _, cidr := range cidrs {
		_, network, err := net.ParseCIDR(cidr)
		if err != nil {
			panic("netsecurity: invalid disallowed CIDR " + cidr + ": " + err.Error())
		}
		nets = append(nets, network)
	}
	return nets
}()

// DisallowedIP reports whether ip is not a public fetch target. IPv4-mapped
// IPv6 is normalized before checking the standard library classes and the
// additional non-public CIDRs. A nil address fails closed.
func DisallowedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if v4 := ip.To4(); v4 != nil {
		ip = v4
	}
	if ip.IsUnspecified() || ip.IsLoopback() || ip.IsMulticast() ||
		ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsPrivate() {
		return true
	}
	for _, network := range disallowedNetworks {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}
