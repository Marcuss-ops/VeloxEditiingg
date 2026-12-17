package worker

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"time"

	sharednetsecurity "velox-shared/netsecurity"
)

var assetTransport = &http.Transport{
	MaxIdleConns:        128,
	MaxIdleConnsPerHost: 64,
	IdleConnTimeout:     90 * time.Second,
	ForceAttemptHTTP2:   true,
	DialContext:         dialPublicAssetAddress,
}

// dialPublicAssetAddress pins a hostname to a validated DNS answer for this
// connection. Every returned address must be public, and the actual dial uses
// that validated IP so a second DNS lookup cannot rebind the destination.
func dialPublicAssetAddress(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	var ips []net.IP
	if ip := net.ParseIP(host); ip != nil {
		ips = []net.IP{ip}
	} else {
		ips, err = net.DefaultResolver.LookupIP(ctx, "ip", host)
		if err != nil {
			return nil, err
		}
	}
	if err := validateAssetSourceIPs(ips); err != nil {
		return nil, err
	}
	dialer := net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}
	var lastErr error
	for _, ip := range ips {
		conn, dialErr := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if dialErr == nil {
			return conn, nil
		}
		lastErr = dialErr
	}
	return nil, lastErr
}

func validateAssetSourceIPs(ips []net.IP) error {
	if len(ips) == 0 {
		return fmt.Errorf("asset source host has no addresses")
	}
	for _, ip := range ips {
		if sharednetsecurity.DisallowedIP(ip) {
			return fmt.Errorf("asset source resolved to a non-public address")
		}
	}
	return nil
}
