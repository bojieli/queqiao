package pep

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"golang.org/x/net/route"
)

// The socket is bound to one address family. Churn in the other family
// neither changes that socket's route nor invalidates its live connections.
func sameUplinkFamily(source string, address route.Addr) bool {
	ip, err := netip.ParseAddr(source)
	if err != nil {
		return true
	}
	switch address.(type) {
	case *route.Inet4Addr:
		return ip.Unmap().Is4()
	case *route.Inet6Addr:
		return ip.Is6() && !ip.Is4In6()
	default:
		return false
	}
}

func uplinkAddressChanged(m *route.InterfaceAddrMessage, source string) bool {
	return len(m.Addrs) > syscall.RTAX_IFA && sameUplinkFamily(source, m.Addrs[syscall.RTAX_IFA])
}

func defaultRouteGateway(m *route.RouteMessage, source string) string {
	if m.Err != nil || len(m.Addrs) <= syscall.RTAX_GATEWAY {
		return ""
	}
	var zero bool
	switch a := m.Addrs[syscall.RTAX_DST].(type) {
	case *route.Inet4Addr:
		zero = a.IP == [4]byte{}
	case *route.Inet6Addr:
		zero = a.IP == [16]byte{}
	}
	if !zero || !sameUplinkFamily(source, m.Addrs[syscall.RTAX_DST]) {
		return ""
	}
	switch a := m.Addrs[syscall.RTAX_GATEWAY].(type) {
	case *route.Inet4Addr:
		return net.IP(a.IP[:]).String()
	case *route.Inet6Addr:
		return net.IP(a.IP[:]).String()
	}
	return ""
}

func uplinkGateway(index int, source string) string {
	rib, err := route.FetchRIB(syscall.AF_UNSPEC, route.RIBTypeRoute, 0)
	if err != nil {
		return ""
	}
	messages, err := route.ParseRIB(route.RIBTypeRoute, rib)
	if err != nil {
		return ""
	}
	var gateways []string
	seen := make(map[string]bool)
	for _, message := range messages {
		if m, ok := message.(*route.RouteMessage); ok && m.Index == index {
			if gateway := defaultRouteGateway(m, source); gateway != "" && !seen[gateway] {
				seen[gateway] = true
				gateways = append(gateways, gateway)
			}
		}
	}
	sort.Strings(gateways)
	return strings.Join(gateways, ",")
}

// AF_ROUTE preserves message boundaries. Each receive starts with the routing
// message length, version and type. Reject lookups before ParseRIB allocates.
func uplinkRouteMessage(packet []byte) route.Message {
	if len(packet) < 4 {
		return nil
	}
	switch packet[3] {
	case syscall.RTM_ADD, syscall.RTM_DELETE, syscall.RTM_CHANGE,
		syscall.RTM_IFINFO, syscall.RTM_IFINFO2, syscall.RTM_NEWADDR, syscall.RTM_DELADDR:
	default:
		return nil
	}
	messages, err := route.ParseRIB(route.RIBTypeRoute, packet)
	if err != nil || len(messages) != 1 {
		return nil
	}
	m := messages[0]
	// Host and neighbor route churn cannot change the default gateway.
	if r, ok := m.(*route.RouteMessage); ok && defaultRouteGateway(r, "") == "" {
		return nil
	}
	return m
}

// All clients receive the same kernel notifications. One socket per process
// avoids multiplying kernel deliveries and reader wakeups by provider count.
type uplinkRouteMonitor struct {
	sync.Mutex
	file      *os.File
	listeners map[chan struct{}]func(route.Message)
}

var darwinUplinkMonitor uplinkRouteMonitor

func (monitor *uplinkRouteMonitor) subscribe(ctx context.Context, events chan struct{}, listener func(route.Message)) bool {
	monitor.Lock()
	defer monitor.Unlock()
	if monitor.file == nil {
		fd, err := syscall.Socket(syscall.AF_ROUTE, syscall.SOCK_RAW, 0)
		if err != nil {
			return false
		}
		syscall.CloseOnExec(fd)
		if err := syscall.SetNonblock(fd, true); err != nil {
			_ = syscall.Close(fd)
			return false
		}
		monitor.file = os.NewFile(uintptr(fd), "queqiao-uplink-events")
		monitor.listeners = make(map[chan struct{}]func(route.Message))
		go monitor.read(monitor.file)
	}
	monitor.listeners[events] = listener
	context.AfterFunc(ctx, func() {
		monitor.Lock()
		defer monitor.Unlock()
		delete(monitor.listeners, events)
		if len(monitor.listeners) == 0 && monitor.file != nil {
			_ = monitor.file.Close()
			monitor.file = nil
		}
	})
	return true
}

func (monitor *uplinkRouteMonitor) read(file *os.File) {
	buffer := make([]byte, 64*1024)
	for {
		n, err := file.Read(buffer)
		if errors.Is(err, syscall.ENOBUFS) {
			// The periodic poll reconciles any notifications the kernel dropped.
			continue
		}
		if err != nil {
			monitor.Lock()
			if monitor.file == file {
				_ = file.Close()
				monitor.file = nil
				monitor.listeners = nil // existing clients still poll
			}
			monitor.Unlock()
			return
		}
		m := uplinkRouteMessage(buffer[:n])
		if m == nil {
			continue
		}
		monitor.Lock()
		if monitor.file != file {
			monitor.Unlock()
			return
		}
		// Listeners only inspect a published snapshot and signal a buffered
		// channel. No provider performs I/O while the monitor lock is held.
		for _, listener := range monitor.listeners {
			listener(m)
		}
		monitor.Unlock()
	}
}

// Only the physical interface can invalidate a client's live connections.
func (flags uplinkInterfaceFlags) changed(message route.Message, path *uplinkObservation, bound bool) bool {
	if path.index == 0 {
		return false
	}
	switch m := message.(type) {
	case *route.InterfaceMessage:
		if m.Index == path.index {
			old, known := flags[m.Index]
			flags[m.Index] = m.Flags
			return !known || old != m.Flags
		}
	case *route.InterfaceAddrMessage:
		return m.Index == path.index && uplinkAddressChanged(m, path.address)
	case *route.RouteMessage:
		return m.Index == path.index && (!bound || m.Flags&syscall.RTF_IFSCOPE != 0) && defaultRouteGateway(m, path.address) != ""
	}
	return false
}

type uplinkInterfaceFlags map[int]int

func (c *Client) uplinkEvents(ctx context.Context, physical *atomic.Pointer[uplinkObservation]) <-chan struct{} {
	events := make(chan struct{}, 1)
	flags := make(uplinkInterfaceFlags)
	bound := c.cfg.LocalAddress != ""
	if !darwinUplinkMonitor.subscribe(ctx, events, func(m route.Message) {
		if flags.changed(m, physical.Load(), bound) {
			notifyActivity(events)
		}
	}) {
		return nil
	}
	return events
}
