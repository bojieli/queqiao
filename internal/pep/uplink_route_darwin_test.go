package pep

import (
	"context"
	"os"
	"syscall"
	"testing"
	"time"

	"golang.org/x/net/route"
)

func TestUplinkGatewayIgnoresOtherAddressFamily(t *testing.T) {
	v4 := &route.RouteMessage{Addrs: make([]route.Addr, syscall.RTAX_MAX)}
	v4.Addrs[syscall.RTAX_DST] = &route.Inet4Addr{}
	v4.Addrs[syscall.RTAX_GATEWAY] = &route.Inet4Addr{IP: [4]byte{192, 168, 1, 1}}
	v6 := &route.RouteMessage{Addrs: make([]route.Addr, syscall.RTAX_MAX)}
	v6.Addrs[syscall.RTAX_DST] = &route.Inet6Addr{}
	v6.Addrs[syscall.RTAX_GATEWAY] = &route.Inet6Addr{IP: [16]byte{0xfe, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}}
	for _, test := range []struct {
		name, source string
		message      *route.RouteMessage
		want         string
	}{
		{"ipv4 keeps ipv4", "192.168.1.2", v4, "192.168.1.1"},
		{"ipv4 ignores ipv6", "192.168.1.2", v6, ""},
		{"scoped ipv6 ignores ipv4", "fe80::2%en0", v4, ""},
		{"ipv6 ignores ipv4", "2001:db8::2", v4, ""},
		{"ipv6 keeps ipv6", "2001:db8::2", v6, "fe80::1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := defaultRouteGateway(test.message, test.source); got != test.want {
				t.Fatalf("gateway=%q want %q", got, test.want)
			}
		})
	}
}

func TestUplinkAddressIgnoresOtherFamily(t *testing.T) {
	m := &route.InterfaceAddrMessage{Addrs: make([]route.Addr, syscall.RTAX_MAX)}
	m.Addrs[syscall.RTAX_IFA] = &route.Inet6Addr{IP: [16]byte{0x20, 1, 0xd, 0xb8}}
	if uplinkAddressChanged(m, "192.168.1.2") {
		t.Fatal("IPv6 address churn reset an IPv4 pool")
	}
	if !uplinkAddressChanged(m, "2001:db8::2") {
		t.Fatal("lost IPv6 address event")
	}
	m.Addrs[syscall.RTAX_IFA] = &route.Inet4Addr{IP: [4]byte{192, 168, 1, 3}}
	if !uplinkAddressChanged(m, "192.168.1.2") {
		t.Fatal("lost IPv4 address event")
	}
	if uplinkAddressChanged(m, "2001:db8::2") {
		t.Fatal("IPv4 address churn reset an IPv6 pool")
	}
}

func TestUplinkRouteMessage(t *testing.T) {
	for _, tt := range []struct {
		name string
		typ  int
		dst  [4]byte
		want bool
	}{
		{"miss", syscall.RTM_MISS, [4]byte{}, false},
		{"lookup", syscall.RTM_GET, [4]byte{}, false},
		{"host route", syscall.RTM_ADD, [4]byte{10, 0, 0, 1}, false},
		{"new default", syscall.RTM_ADD, [4]byte{}, true},
		{"changed default", syscall.RTM_CHANGE, [4]byte{}, true},
		{"removed default", syscall.RTM_DELETE, [4]byte{}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			msg := route.RouteMessage{Version: syscall.RTM_VERSION, Type: tt.typ, Addrs: make([]route.Addr, syscall.RTAX_MAX)}
			msg.Addrs[syscall.RTAX_DST] = &route.Inet4Addr{IP: tt.dst}
			msg.Addrs[syscall.RTAX_GATEWAY] = &route.Inet4Addr{IP: [4]byte{10, 0, 0, 254}}
			p, err := msg.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			if got := uplinkRouteMessage(p) != nil; got != tt.want {
				t.Fatalf("dispatched=%t, want %t", got, tt.want)
			}
			if tt.typ == syscall.RTM_MISS && testing.AllocsPerRun(100, func() { uplinkRouteMessage(p) }) != 0 {
				t.Fatal("route misses allocated")
			}
		})
	}
}

func TestUplinkRouteMonitorSharesSocketUntilLastCancel(t *testing.T) {
	var monitor uplinkRouteMonitor
	subscribe := func() context.CancelFunc {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		if !monitor.subscribe(ctx, make(chan struct{}, 1), func(route.Message) {}) {
			t.Fatal("failed to open routing socket")
		}
		return cancel
	}
	snapshot := func() (*os.File, int) {
		monitor.Lock()
		defer monitor.Unlock()
		return monitor.file, len(monitor.listeners)
	}
	wait := func(want *os.File, n int) {
		t.Helper()
		end := time.Now().Add(3 * time.Second)
		for time.Now().Before(end) {
			if file, count := snapshot(); file == want && count == n {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatalf("monitor did not reach %d listeners on expected socket", n)
	}
	first := subscribe()
	file, _ := snapshot()
	second := subscribe()
	wait(file, 2)
	first()
	wait(file, 1)
	second()
	wait(nil, 0)
	third := subscribe()
	reopened, _ := snapshot()
	if reopened == nil || reopened == file {
		t.Fatal("did not reopen socket after last subscriber left")
	}
	third()
	wait(nil, 0)
}

func TestUplinkNotificationsUsePolledInterface(t *testing.T) {
	flags := make(uplinkInterfaceFlags)
	path := &uplinkObservation{address: "10.0.0.1", index: 4}
	info := &route.InterfaceMessage{Index: 4, Flags: syscall.IFF_UP}
	if !flags.changed(info, path, true) || flags.changed(info, path, true) {
		t.Fatal("expected one notification for repeated interface flags")
	}
	info.Flags = 0
	if !flags.changed(info, path, true) {
		t.Fatal("missed link down")
	}
	addr := &route.InterfaceAddrMessage{Index: 5, Addrs: make([]route.Addr, syscall.RTAX_MAX)}
	addr.Addrs[syscall.RTAX_IFA] = &route.Inet4Addr{}
	if flags.changed(addr, path, true) {
		t.Fatal("another interface reset the uplink")
	}
	path.index = 5
	if !flags.changed(addr, path, true) {
		t.Fatal("missed address change on newly polled interface")
	}
	msg := &route.RouteMessage{Index: 5, Addrs: make([]route.Addr, syscall.RTAX_MAX)}
	msg.Addrs[syscall.RTAX_DST] = &route.Inet4Addr{}
	msg.Addrs[syscall.RTAX_GATEWAY] = &route.Inet4Addr{IP: [4]byte{10, 0, 0, 254}}
	if flags.changed(msg, path, true) || !flags.changed(msg, path, false) {
		t.Fatal("unexpected unscoped default route handling")
	}
	msg.Flags = syscall.RTF_IFSCOPE
	if !flags.changed(msg, path, true) {
		t.Fatal("missed scoped default route change")
	}
}
