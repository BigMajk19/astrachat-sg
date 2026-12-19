package main

import (
	"context"
	"net"
	"strings"
	"sync"
	"sync/atomic"
)

// ---- Android ----
//
// Android has no /etc/resolv.conf, so without help Go asks 127.0.0.1:53, where nothing answers. AstraChat sends the
// DNS servers of the phone's network at the start ("dns" in "start") and again whenever the network changes ("dns"
// command): after a switch from Wi-Fi to mobile data the old servers no longer answer, and without the new ones the
// connection could never come back. Public resolvers come after the network's own, for a network whose servers are
// not known or do not answer. On Windows AstraChat sends no list and the system resolver stays.

// fallbackDNS: tried after the network's servers.
var fallbackDNS = []string{"1.1.1.1", "8.8.8.8", "2606:4700:4700::1111", "2001:4860:4860::8888"}

var (
	dnsServers atomic.Pointer[[]string] // host:port, the network's first
	dnsCurrent atomic.Uint32            // the server asked now; it stays while it answers
	dnsInstall sync.Once
)

// useDNS takes the servers of the phone's network (IP addresses only). nil: not on Android, nothing changes.
func useDNS(servers []string) {
	if servers == nil {
		return
	}
	addrs := dnsAddresses(servers)
	dnsServers.Store(&addrs)
	dnsCurrent.Store(0)
	dnsInstall.Do(func() {
		net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: dialDNS}
	})
}

// dnsAddresses: up to 4 of the network's servers, then the public ones, each once.
func dnsAddresses(servers []string) []string {
	var addrs []string
	seen := map[string]bool{}
	add := func(s string) {
		ip := net.ParseIP(strings.TrimSpace(s))
		if ip == nil || ip.IsUnspecified() {
			return
		}
		addr := net.JoinHostPort(ip.String(), "53")
		if !seen[addr] {
			seen[addr] = true
			addrs = append(addrs, addr)
		}
	}
	for _, s := range servers {
		if len(addrs) < 4 {
			add(s)
		}
	}
	for _, s := range fallbackDNS {
		add(s)
	}
	return addrs
}

// dialDNS connects to the server in use; one that cannot be reached, or that does not answer in time, gives its
// place to the next.
func dialDNS(ctx context.Context, network, _ string) (net.Conn, error) {
	addrs := *dnsServers.Load()
	var d net.Dialer
	var last error
	for range addrs {
		i := dnsCurrent.Load()
		conn, err := d.DialContext(ctx, network, addrs[i%uint32(len(addrs))])
		if err == nil {
			switch c := conn.(type) {
			case *net.UDPConn: // must stay a PacketConn: Go reads DNS over it as packets
				return &dnsUDP{UDPConn: c, index: i}, nil
			default:
				return &dnsStream{Conn: conn, index: i}, nil
			}
		}
		last = err
		dnsCurrent.CompareAndSwap(i, i+1)
	}
	return nil, last
}

// dnsFailed moves on to the next server, unless another lookup has already.
func dnsFailed(index uint32, err error) {
	if err != nil {
		dnsCurrent.CompareAndSwap(index, index+1)
	}
}

type dnsUDP struct {
	*net.UDPConn
	index uint32
}

func (c *dnsUDP) Read(b []byte) (int, error) {
	n, err := c.UDPConn.Read(b)
	dnsFailed(c.index, err)
	return n, err
}

type dnsStream struct {
	net.Conn
	index uint32
}

func (c *dnsStream) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	dnsFailed(c.index, err)
	return n, err
}
