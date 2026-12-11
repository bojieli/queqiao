package pep

import (
	"context"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/apernet/quic-go"
	"github.com/bojieli/queqiao/internal/classifier"
	wancongestion "github.com/bojieli/queqiao/internal/congestion"
	"github.com/bojieli/queqiao/internal/flowmeta"
	"github.com/bojieli/queqiao/internal/identity"
	"github.com/bojieli/queqiao/internal/limiter"
	"github.com/bojieli/queqiao/internal/memlimit"
	"github.com/bojieli/queqiao/internal/metrics"
	"github.com/bojieli/queqiao/internal/pathmodel"
	"github.com/bojieli/queqiao/internal/portmux"
	"github.com/bojieli/queqiao/internal/profile"
	"github.com/bojieli/queqiao/internal/protocol"
	"github.com/bojieli/queqiao/internal/session"
	"github.com/bojieli/queqiao/internal/socks5"
)

// A peer that accepts a replacement stream and immediately closes it must not
// cause an endless replacement storm while the application waits for a final
// FIN. Recovery is deliberately finite; the logical flow then fails closed
// and the caller can retry.
const (
	maxTCPFallbackLanes      = 16
	defaultClientMaxSessions = 2048
	defaultMaxPendingOpens   = 256
	flowOpenRetryBaseDelay   = 500 * time.Millisecond

	maxLaneRecoveryAttempts = 8
	laneRecoveryResetAfter  = 5 * time.Minute
	// A rejected speculative lane must not be reopened on every scheduler tick.
	// The backoff is intentionally shorter than a normal bulk request timeout,
	// but long enough to collect a fresh throughput/RTT sample on the surviving
	// control lane before trying another independent QUIC path.
	minLaneProbeBackoff  = 10 * time.Second
	maxLaneProbeBackoff  = 60 * time.Second
	maxLaneProbeAttempts = 4
	// laneDecisionInterval spaces the lane probe's samples. It bounds how fast
	// the search can converge: a baseline costs two decisions and judging a
	// probed lane costs three more, so a flow reaches its second bulk lane
	// about five intervals after it is classified as bulk. Shorter intervals
	// make each goodput sample noisier -- at a 200ms RTT, 500ms is roughly two
	// round trips of evidence -- and the probe's bias against striping is what
	// keeps that noise from producing false positives.
	laneDecisionInterval = 500 * time.Millisecond
	// Start the authenticated join slightly before the classifier's final bulk
	// transition. The lane is attached but carries no NEW/interactive DATA, so
	// this only overlaps its lossy QUIC handshake with the tail of classification.
	bulkLanePrewarmBytes = 64 * 1024
	bulkLanePrewarmAge   = 500 * time.Millisecond
	bulkLaneAsymmetry    = 8
)

type ClientConfig struct {
	ListenAddr   string
	RemoteAddr   string
	LocalAddress string
	// SocketControl is invoked after an outer socket is created and before it
	// is bound or connected. Mobile VPN clients use it to exempt Queqiao's own
	// TCP and UDP sockets from the virtual interface. A failure aborts the dial;
	// silently continuing would route the tunnel through itself.
	SocketControl func(network, address string, conn syscall.RawConn) error
	// SOCKSAuth optionally requires RFC 1929 username/password on the local
	// SOCKS5 listener. It is nil for the loopback-private listener used by the
	// desktop agent and the mobile packet tunnel, and set when the listener is
	// reachable by other applications on the same host, as in Android export
	// mode where loopback is shared across every installed app.
	SOCKSAuth   *socks5.Credentials
	Credentials identity.ClientCredentials
	// Profile names the deployment this client is running in, and carries the
	// policy that differs between deployments. The zero value is the supported
	// access-link profile, so a caller that does not choose gets the behaviour
	// the published measurements describe.
	Profile profile.Profile
	// FlowMetadataSocket is a local capture agent's lookup socket. Empty
	// disables the lookup and is the default: a deployment without an agent
	// behaves exactly as it did before this existed.
	FlowMetadataSocket string
	// FlowMetadataTimeout bounds one lookup. It runs on the accept path, so an
	// agent that has wedged costs a flow a millisecond rather than its
	// handshake.
	FlowMetadataTimeout time.Duration
	ChunkSize           int
	DialTimeout         time.Duration
	HandshakeTimeout    time.Duration
	FlowIdleTimeout     time.Duration
	FlowMaxLifetime     time.Duration
	MaxSessions         int
	// SessionLimit optionally shares admission across several clients in one
	// process. Nil gives this client its own MaxSessions-sized limit.
	SessionLimit *SessionLimit
	// Budget optionally shares the aggregate byte budget across several
	// clients in one process. Nil derives a private budget from
	// AggregateBytesPerSec, which paces this client alone; a multi-provider
	// process must share one budget or it offers the configured total once
	// per provider.
	Budget *limiter.Budget
	// MaxPendingOpens bounds flows that are still establishing their remote
	// transport. Keeping this separate from MaxSessions prevents a failed
	// endpoint and its retries from occupying every healthy-flow slot.
	MaxPendingOpens int
	Transport       TransportKind
	// TCPFallbackLanes is the number of independent TLS/TCP connections used
	// for a classified bulk flow. Values above one never affect QUIC.
	TCPFallbackLanes int
	// EnableQUICPool keeps one persistent QUIC connection for initial and
	// control streams, and is what makes opening a flow cost nothing.
	//
	// Without it every flow dials its own connection, and so pays a handshake
	// and a congestion ramp from the initial window before it carries a byte.
	// Measured live on a 38% erasure path, a small flow cost 0.64 s, 1.11 s and
	// 14.77 s on three attempts unpooled -- the last being a handshake that
	// lost packets -- against 0.302, 0.292 and 0.300 pooled, which is one round
	// trip and nothing else.
	//
	// It was opt-in because bulk on a pooled connection to a Reno peer measured
	// worse than an independent lane. That reason has gone: the peer runs the
	// erasure controller, the scheduler already moves classified bulk off the
	// pooled connection onto lanes of its own, and bulk measured the same
	// either way (0.85-1.15 MB/s pooled against 0.86-1.02 unpooled).
	EnableQUICPool bool
	// WaitForOpenAcknowledgement makes a flow wait for OPEN_OK before telling
	// the application its connection is up. It is off by default, so a flow on
	// a connection that is already established costs no round trips at all.
	//
	// Waiting costs exactly one round trip per flow, and an application opens
	// a flow far more often than it opens a connection. Measured across an
	// emulated 300 ms path, a first flow costs 922 ms -- a QUIC handshake, an
	// authentication exchange and an open -- and every flow after it cost 306
	// ms, which is one round trip of pure waiting on a pool that was already
	// up. That is the cost this removes: request bytes now leave with the open
	// rather than a round trip behind it.
	//
	// What is given up is the ability to answer SOCKS with a precise failure.
	// The flow reader still validates the eventual OPEN_OK and propagates a
	// typed RESET, so an unreachable destination becomes a connection that
	// opens and then closes rather than one that never opens. Set this when a
	// caller needs the distinction more than it needs the round trip.
	WaitForOpenAcknowledgement bool
	// UDPOnStream keeps SOCKS UDP packets on the lane's control stream even
	// where the QUIC connection negotiated datagrams. It is the control for
	// measuring the datagram substrate against the one it replaced, and both
	// endpoints must be set the same way for the comparison to mean anything.
	UDPOnStream bool
	// WireVersions lists the data-plane wire versions this client offers, in
	// its order of preference. Empty offers every version this build speaks,
	// newest first. The gateway chooses among them, so a client reaches a
	// gateway of either generation; a single version pins every connection to
	// it. Whatever a flow's first lane negotiates, every lane that later joins
	// the flow speaks too.
	WireVersions []byte
	Congestion   CongestionControlKind
	// CCAPI selects how QUIC congestion controllers are driven; see
	// CCAPIVersion. Empty is v1.
	CCAPI CCAPIVersion
	// Sched selects how a QUIC connection orders the classes of work it
	// sends; see SchedMode. Empty is legacy. Class requires CCAPI v2.
	Sched SchedMode
	// CongestionScope selects what one congestion controller governs; see
	// CongestionScope. Empty is connection. Path requires CCAPI v2 and
	// Sched class.
	CongestionScope CongestionScope
	// CodedRetry selects the coded-retry bundle; see CodedRetryMode. Empty
	// is legacy.
	CodedRetry                    CodedRetryMode
	BrutalBytesPerSec             uint64
	AdaptiveMinBytesSec           uint64
	AdaptiveMaxBytesSec           uint64
	AggregateBytesPerSec          uint64
	InteractiveReserveBytesPerSec uint64
	// StreamReceiveWindow and ConnectionReceiveWindow override the QUIC
	// receive windows. Zero selects the defaults, which match TUIC.
	StreamReceiveWindow     uint64
	ConnectionReceiveWindow uint64
	// Maximum windows disable quic-go's otherwise large receive-window growth.
	// Zero keeps the high-throughput defaults. Resource-constrained clients set
	// initial and maximum to the same bounded values.
	MaxStreamReceiveWindow     uint64
	MaxConnectionReceiveWindow uint64
	MaxIncomingStreams         int64
	// MemoryLimits is required by resource-constrained clients. Nil retains
	// the throughput-oriented defaults used by servers and desktop clients.
	MemoryLimits *MemoryLimits
	// Memory selects the memory-ownership bundle; empty is legacy.
	Memory MemoryMode
	// Classifier selects the flow-classifier bundle; see ClassifierMode.
	// Empty is legacy.
	Classifier ClassifierMode
	// Topology selects how flows are placed on QUIC connections; see
	// Topology. Empty is isolated. Single requires CongestionScope path and
	// EnableQUICPool.
	Topology Topology
	// TopologyFanOut, above one and only under TopologySingle, is an
	// explicit fan-out: at most this many QUIC connections per path, the
	// extra ones carrying bulk flows that would otherwise share the preferred
	// connection with another flow (§7; see Client.fanOutWanted). Zero or one
	// is off, the default. It is bounded by the profile's bulk pool.
	TopologyFanOut int
	// Recovery selects who owns QUIC recovery; see RecoveryMode. Empty is
	// flow (today's per-flow rescue). Carrier requires Topology single and
	// CodedRetry sticky.
	Recovery RecoveryMode
	// CarrierRecovery holds the carrier manager's thresholds under
	// Recovery carrier; zero values select the design's provisional
	// defaults.
	CarrierRecovery CarrierRecoveryConfig
	Metrics         *metrics.Registry
	// FallbackDelay is when AUTO starts connecting its warm-standby TCP
	// candidate. It is not a deadline for QUIC and not a transport-selection
	// race.
	FallbackDelay time.Duration
	// FallbackGrace is how long a ready TCP standby waits for QUIC. Expiry may
	// serve the current flow over TCP, but it is neutral UDP evidence. With a
	// pool, the QUIC attempt continues in the background so later flows can
	// return to the preferred transport.
	//
	// It is a floor: on a high-RTT path a fixed window is too short for the
	// QUIC handshake to finish, so the client silently rides TCP. When
	// FallbackGraceRTTFactor is positive the effective window is scaled by the
	// observed round-trip time, clamped to [FallbackGrace, FallbackGraceMax].
	FallbackGrace time.Duration
	// FallbackGraceRTTFactor multiplies the observed path RTT to derive the
	// adaptive QUIC preference window. Zero disables adaptation (the fixed
	// FallbackGrace is used). A handshake costs several round trips, so values
	// well above 1 are appropriate; the default is tuned for lossy long-haul
	// paths where a QUIC handshake can need a dozen or more RTTs.
	FallbackGraceRTTFactor float64
	// FallbackGraceMax caps the adaptive window so a pathological RTT cannot
	// stall the first flow indefinitely. Zero means no cap.
	FallbackGraceMax    time.Duration
	UDPFailureThreshold int
	UDPCooldown         time.Duration
	// HopPortCount enables reactive UDP port hopping to evade per-port GFW
	// blocking. 0 and 1 both mean disabled. Values ≥ 2 cause the client to
	// maintain a pool of that many ports derived from the provider ID and hop
	// reactively when sustained zero-receive loss is detected.
	HopPortCount int
	Logger       *slog.Logger

	// CarrierShadow runs the carrier-liveness observer beside today's
	// recovery; see CarrierShadowConfig. Off by default; it never changes a
	// decision.
	CarrierShadow CarrierShadowConfig
}

type Client struct {
	// flowMeta asks a local capture agent what produced a flow. Nil when no
	// agent is configured, which is the default.
	flowMeta *flowmeta.Lookup
	cfg      ClientConfig
	// pathPrincipal names this client's identity in path keys under
	// congestion=path; empty in a client built without NewClient, which
	// then shares the process-wide client label.
	pathPrincipal string
	// windowCredit is the receive-window credit topology=single grants its
	// preferred connections, bounded over every live one (topology.go).
	windowCredit windowCredit
	// uplinkGeneration counts uplink changes (watchUplink). It is part of
	// the client's path keys: two networks can hand out the same private
	// address, so the source address alone does not tell their paths apart.
	uplinkGeneration atomic.Uint64
	// observedRTT caches the most recent lane's measured round trip (nanoseconds) so
	// the adaptive fallback grace can scale with the path. Updated on every
	// authenticated lane; zero until the first dial.
	observedRTT   atomic.Int64
	udpHealth     *udpHealth
	budget        *limiter.Budget
	sessionLimit  *SessionLimit
	sendMemory    *memlimit.Budget
	receiveMemory *memlimit.Budget
	memoryLimits  flowMemoryLimits
	metrics       *metrics.Registry

	credentialsMu sync.RWMutex
	credentials   identity.ClientCredentials

	// One QUIC generation can carry many independent PEP streams. A generation
	// is replaced as a unit: all callers wait on the same in-flight dial, so a
	// dead shared connection causes one handshake rather than one handshake per
	// affected flow. The dial has a client lifetime of its own and is not
	// cancelled merely because the first flow waiting for it goes away.
	quicMu sync.Mutex
	// serving is the context ServeListener runs under, so that work the
	// client starts on its own -- a replacement for a pooled connection that
	// went silent -- ends with it rather than outliving the listener.
	serving         atomic.Pointer[context.Context]
	quicGeneration  *controlQUICGeneration
	quicDial        *controlQUICDial
	quicEpoch       uint64
	resumeMu        sync.Mutex
	resumeState     suspendWatchState
	readSuspendTime func() (time.Duration, error)
	// transientUDPLogNS rate-limits an otherwise synchronized burst of local
	// route errors while still counting every suppressed send in metrics.
	transientUDPLogNS atomic.Int64
	// hopWalk is the client-wide hop port selection state, built lazily on
	// the first hop-enabled dial so all dials share one walk.
	hopWalkOnce sync.Once
	hopWalk     *portmux.HopWalk
	// openFlowForTest stands in for one flow-open attempt, so the retry policy
	// can be tested without a network that loses things on demand.
	openFlowForTest               func() (*openedFlow, error)
	probeControlGenerationForTest func(context.Context, *controlQUICGeneration, time.Duration) error
	probeBulkConnectionForTest    func(context.Context, *bulkConn, time.Duration) error
	// openJoinLaneForTest controls handshake completion during manager shutdown.
	openJoinLaneForTest func(context.Context, TransportKind, uint64) (*mpLane, error)
	// flowOpenRetryDelayForTest makes retry timing deterministic without
	// weakening the production jitter shared by concurrent callers.
	flowOpenRetryDelayForTest func(failedAttempt int) time.Duration
	// dialPipelinedFlowForTest isolates the cold-flow transport race from the
	// network in state-machine tests.
	dialPipelinedFlowForTest func(context.Context, TransportKind, []byte) (*openedFlow, error)
	// dialAuthenticatedLaneForTest isolates the pooled transport race. The
	// production path still goes through dialAuthenticatedLane; tests can make
	// TCP ready before QUIC without relying on scheduler timing or live loss.
	dialAuthenticatedLaneForTest func(context.Context, TransportKind) (*authenticatedLane, error)
	// disableStallWatchdogForTest keeps the flow stall watchdog off, so tests
	// that pin exact dial counts see only the recovery they injected, not
	// rescue rounds the watchdog starts on a slow runner.
	disableStallWatchdogForTest bool
	// flowClockForTest, when set, is every flow's clock: its idle limit and
	// its classification read it instead of time.Now, so a test can move a
	// flow through an hour of idleness without waiting one.
	flowClockForTest func() time.Time
	// flowLimitTickerForTest, when set, is every flow's limitTicker.
	flowLimitTickerForTest func() (<-chan time.Time, func(), func())
	// flowStartedForTest, if set, is handed every flow the client starts,
	// so a test can act on its lanes as the transport would.
	flowStartedForTest func(*multipathFlow)

	// quicPoolActive counts flows currently sharing the pooled control
	// connection. A bulk flow only needs to move off it when another flow
	// would otherwise queue behind its congestion window.
	quicPoolActive atomic.Int64
	// bulkMu protects a bounded set of pre-authenticated secondary QUIC
	// connections used only for fast lane joins. Keeping them separate from
	// the control pool preserves the control lane's congestion state while
	// avoiding a fresh QUIC handshake at the bulk-promotion boundary.
	//
	// Each connection carries at most one lane at a time. Multiplexing several
	// lanes of one flow onto a single connection would give them one 4-tuple
	// and one congestion controller, which is what a single TUIC connection
	// already provides: measured on a path that polices per source address,
	// striping over a shared connection produced no gain at all. A connection
	// is retained after its lane is released so a later flow still skips the
	// handshake.
	bulkMu    sync.Mutex
	bulkConns []*bulkConn
	bulkEpoch uint64
	bulkDials map[*byte]context.CancelFunc

	// pendingOpens admits only bounded remote setup work. It is deliberately
	// non-blocking: callers beyond the bound are rejected promptly, release
	// their total-session slot, and leave capacity for established flows.
	pendingOpens chan struct{}

	// carrierShadow is the carrier-liveness observer; nil when it is off.
	carrierShadow *carrierShadow
	// carriers is the carrier manager under recovery=carrier; nil otherwise.
	carriers *carrierManager
}

// SessionLimit bounds concurrent local SOCKS sessions across one or more
// clients. Admission is deliberately non-blocking so an overloaded listener
// can reject promptly instead of accumulating unauthenticated local sockets.
//
// A limit may hold a private reservation as well as a share of a pool common
// to every client. The reservation is what keeps a quiet provider able to
// admit new flows while a busy sibling holds most of the common pool: a
// failover target which cannot accept a session is not a failover target.
type SessionLimit struct {
	reserved chan struct{}
	shared   chan struct{}
}

// sessionSlot returns one admitted session to the pool it came from.
type sessionSlot struct {
	pool chan struct{}
}

func (s sessionSlot) release() {
	if s.pool != nil {
		<-s.pool
	}
}

func NewSessionLimit(max int) (*SessionLimit, error) {
	if max < 1 || max > maxConfiguredSessions {
		return nil, fmt.Errorf("maximum sessions must be between 1 and %d", maxConfiguredSessions)
	}
	return &SessionLimit{shared: make(chan struct{}, max)}, nil
}

// NewSharedSessionLimits divides max across clients so their combined
// admission never exceeds max while each client keeps a private reservation.
// Half the budget is reserved in equal shares and half stays common, so an
// idle provider can still burst into capacity its siblings are not using. When
// max is too small to reserve a slot per client the whole budget stays common.
func NewSharedSessionLimits(max, clients int) ([]*SessionLimit, error) {
	if clients < 1 {
		return nil, errors.New("shared session limits require at least one client")
	}
	if max < 1 || max > maxConfiguredSessions {
		return nil, fmt.Errorf("maximum sessions must be between 1 and %d", maxConfiguredSessions)
	}
	reserve := max / (2 * clients)
	shared := make(chan struct{}, max-reserve*clients)
	limits := make([]*SessionLimit, clients)
	for i := range limits {
		limits[i] = &SessionLimit{shared: shared}
		if reserve > 0 {
			limits[i].reserved = make(chan struct{}, reserve)
		}
	}
	return limits, nil
}

// Reserved reports the slots this limit holds for its own client alone.
func (l *SessionLimit) Reserved() int {
	if l == nil {
		return 0
	}
	return cap(l.reserved)
}

// acquire takes the private reservation first so a client's own capacity is
// never spent on a sibling. A nil limit admits: callers which never configured
// one are unlimited rather than dead.
func (l *SessionLimit) acquire() (sessionSlot, bool) {
	if l == nil {
		return sessionSlot{}, true
	}
	if l.reserved != nil {
		select {
		case l.reserved <- struct{}{}:
			return sessionSlot{pool: l.reserved}, true
		default:
		}
	}
	select {
	case l.shared <- struct{}{}:
		return sessionSlot{pool: l.shared}, true
	default:
		return sessionSlot{}, false
	}
}

// bulkConn is one pre-authenticated secondary QUIC connection reserved for
// bulk lane joins.
type bulkConn struct {
	conn       *quic.Conn
	packet     net.PacketConn
	controller wancongestion.TelemetryProvider
	busy       bool
	idleTimer  *time.Timer // guarded by Client.bulkMu
	idleEpoch  uint64      // guarded by Client.bulkMu
	verified   time.Time   // guarded by Client.bulkMu; handshake or authenticated probe
	closeOnce  sync.Once
}

var errPoolRetired = errors.New("pooled connection retired before OPEN")

// wire is the version the bulk connection negotiated.
func (b *bulkConn) wire() byte {
	wire, _ := protocol.VersionForALPN(b.conn.ConnectionState().TLS.NegotiatedProtocol)
	return wire
}

// bulkConnFits reports whether a bulk connection can carry a lane for the
// flow ctx dials for: one pinned to a version takes only a connection of it.
func bulkConnFits(ctx context.Context, entry *bulkConn) bool {
	wire, pinned := pinnedWire(ctx)
	return !pinned || entry.wire() == wire
}

// controlQUICGeneration owns exactly one shared connection and the packet
// socket beneath it. Keeping ownership in one object makes generation checks
// precise: a late failure from an old stream can retire its own generation but
// can never close the healthy generation which replaced it.
type controlQUICGeneration struct {
	// flows counts the pooled flow streams on this generation, as
	// quicPoolActive counts them across every generation: what fan-out
	// under topology=single judges sharing by.
	flows        atomic.Int64
	borrowMu     sync.Mutex
	borrowers    int
	draining     bool
	probeMu      sync.Mutex
	verified     time.Time
	proofEpoch   uint64
	probe        *controlPathProbe
	lossPath     pathmodel.Model
	prefixBudget prefixRepairBudget
	pendingOpens map[*controlPoolStreamConn]pendingOpen
	id           uint64
	conn         *quic.Conn
	packet       net.PacketConn
	controller   wancongestion.TelemetryProvider
	closeOnce    sync.Once
	// liveness watches for a connection that sends and hears nothing back,
	// so new flows stop being opened on it long before QUIC's idle timeout.
	liveness poolLiveness
	// Silent retirement wakes borrowers still waiting for proof or stream credit.
	borrowing     context.Context
	stopBorrowing context.CancelCauseFunc
	// managed is the carrier manager's view of this connection under
	// recovery=carrier, set before the generation is published; nil
	// otherwise.
	managed *managedCarrier
}

// watchLiveness samples the connection's packet counters until it closes.
//
// Silence is acted on here, not when the next flow asks for the pool. The
// flows opened in the first second after a path dies are the ones a page load
// is waiting on, and waiting for the next one to notice would leave them on the
// dead connection until QUIC's idle timeout. So: once silent, the generation
// stops taking new flows and a replacement is dialed at once. A longer
// silence closes the old connection once any protected OPEN has drained.
func (g *controlQUICGeneration) watchLiveness(onSilent func(*controlQUICGeneration)) {
	ticker := time.NewTicker(poolLivenessInterval)
	defer ticker.Stop()
	reported := false
	for {
		select {
		case <-g.conn.Context().Done():
			return
		case now := <-ticker.C:
			stats := g.conn.ConnectionStats()
			g.liveness.observe(now, stats.PacketsSent, stats.PacketsReceived, stats.SmoothedRTT)
			// Detach before considering a hard close. Admission and detach are
			// serialized by the pool lock, so a previously admitted lossy OPEN
			// has published its drain deadline before we inspect it here.
			if !reported && g.liveness.silent(now) {
				reported = true
				if onSilent != nil {
					onSilent(g)
				}
			}
			if g.liveness.dead(now) && !g.awaitingOpen(now) {
				g.close("queqiao pooled connection stopped answering")
				return
			}
		}
	}
}

func (g *controlQUICGeneration) close(reason string) {
	if g == nil {
		return
	}
	g.closeOnce.Do(func() {
		if g.stopBorrowing != nil {
			g.stopBorrowing(context.Canceled)
		}
		if g.conn != nil {
			_ = g.conn.CloseWithError(0, reason)
		}
		if g.packet != nil {
			_ = g.packet.Close()
		}
	})
}

// controlQUICDial is the singleflight state for one prospective generation.
// done publishes generation and err to every waiter.
type controlQUICDial struct {
	epoch      uint64
	done       chan struct{}
	cancel     context.CancelFunc
	generation *controlQUICGeneration
	err        error
	superseded bool
}

// stopIdleLocked invalidates even a callback that Timer.Stop cannot cancel.
// The owning client's bulkMu must be held for all timer/epoch operations.
func (b *bulkConn) stopIdleLocked() {
	b.idleEpoch++
	if b.idleTimer != nil {
		b.idleTimer.Stop()
		b.idleTimer = nil
	}
}

func (b *bulkConn) close(reason string) {
	b.closeOnce.Do(func() {
		if b.conn != nil {
			_ = b.conn.CloseWithError(0, reason)
		}
		if b.packet != nil {
			_ = b.packet.Close()
		}
	})
}

const bulkPoolIdleTimeout = 30 * time.Second
const defaultFallbackGrace = 2 * time.Second

func NewClient(cfg ClientConfig) (*Client, error) {
	if cfg.ListenAddr == "" || cfg.RemoteAddr == "" {
		return nil, errors.New("client listen and remote addresses are required")
	}
	if err := validateLocalAddressSpec(cfg.LocalAddress); err != nil {
		return nil, err
	}
	if err := cfg.SOCKSAuth.Validate(); err != nil {
		return nil, err
	}
	if err := cfg.Credentials.Validate(time.Now()); err != nil {
		return nil, fmt.Errorf("client identity: %w", err)
	}
	// ChunkSize is a sending policy: how much of a byte stream one DATA frame
	// carries. It is not a receive limit -- protocol.MaxPayload is, and it is
	// fixed by the wire version -- so an out-of-range value is corrected to the
	// default rather than allowed to produce frames the peer must reject.
	if cfg.ChunkSize <= 0 || cfg.ChunkSize > protocol.MaxPayload {
		cfg.ChunkSize = defaultChunkSize
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 10 * time.Second
	}
	if len(cfg.WireVersions) == 0 {
		if forced := testClientWires.Load(); forced != nil {
			cfg.WireVersions = *forced
		}
	}
	wires, err := resolveWireVersions(cfg.WireVersions)
	if err != nil {
		return nil, fmt.Errorf("offered wire versions: %w", err)
	}
	cfg.WireVersions = wires
	if cfg.HandshakeTimeout <= 0 {
		// Long enough for the first connection to an erasing path. The QUIC
		// handshake alone takes about five seconds at 42% loss -- its packets
		// are large, they are lost as often as anything else, and the probe
		// timeouts that recover them double -- and this bound has to cover
		// that and the session's own exchange after it. At ten seconds the
		// first connection was a coin flip, and it is the one connection every
		// flow afterwards is built on.
		cfg.HandshakeTimeout = 30 * time.Second
	}
	if cfg.FlowIdleTimeout <= 0 {
		cfg.FlowIdleTimeout = defaultFlowIdleTimeout
	}
	if cfg.FlowMaxLifetime <= 0 {
		cfg.FlowMaxLifetime = defaultFlowMaxLifetime
	}
	if cfg.FlowIdleTimeout > cfg.FlowMaxLifetime {
		return nil, errors.New("flow idle timeout cannot exceed maximum lifetime")
	}
	if cfg.MaxSessions <= 0 {
		cfg.MaxSessions = defaultClientMaxSessions
	}
	if cfg.MaxSessions > maxConfiguredSessions {
		return nil, fmt.Errorf("maximum sessions must not exceed %d", maxConfiguredSessions)
	}
	if cfg.SessionLimit == nil {
		limit, err := NewSessionLimit(cfg.MaxSessions)
		if err != nil {
			return nil, err
		}
		cfg.SessionLimit = limit
	} else if cfg.SessionLimit.shared == nil {
		return nil, errors.New("shared session limit is not initialized")
	}
	if cfg.MaxPendingOpens <= 0 {
		cfg.MaxPendingOpens = defaultMaxPendingOpens
	}
	if cfg.MaxPendingOpens > maxConfiguredSessions {
		return nil, fmt.Errorf("maximum pending opens must not exceed %d", maxConfiguredSessions)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.New()
	}
	if cfg.Transport == "" {
		cfg.Transport = TransportAuto
	}
	if cfg.Transport != TransportAuto && cfg.Transport != TransportQUIC && cfg.Transport != TransportTCP {
		return nil, fmt.Errorf("unsupported client transport %q", cfg.Transport)
	}
	if cfg.TCPFallbackLanes == 0 {
		cfg.TCPFallbackLanes = 1
	}
	if cfg.TCPFallbackLanes < 1 || cfg.TCPFallbackLanes > maxTCPFallbackLanes {
		return nil, fmt.Errorf("TCP fallback lanes must be between 1 and %d", maxTCPFallbackLanes)
	}
	if cfg.Congestion == "" {
		cfg.Congestion = defaultCongestion()
	}
	if cfg.Congestion != CongestionReno && cfg.Congestion != CongestionBBR && cfg.Congestion != CongestionBBRTUIC && cfg.Congestion != CongestionErasure && cfg.Congestion != CongestionAdaptive && cfg.Congestion != CongestionBrutal {
		return nil, fmt.Errorf("unsupported QUIC congestion controller %q", cfg.Congestion)
	}
	if cfg.Congestion == CongestionBrutal && cfg.BrutalBytesPerSec == 0 {
		return nil, errors.New("brutal congestion requires a positive per-lane byte rate")
	}
	if err := validateBundle(&cfg.CCAPI, cfg.Congestion, cfg.Profile); err != nil {
		return nil, err
	}
	if err := validateSched(&cfg.Sched, cfg.CCAPI); err != nil {
		return nil, err
	}
	if err := validateCongestionScope(&cfg.CongestionScope, cfg.CCAPI, cfg.Sched); err != nil {
		return nil, err
	}
	if err := validateTopology(&cfg.Topology, cfg.CongestionScope, cfg.TopologyFanOut); err != nil {
		return nil, err
	}
	if cfg.Topology == TopologySingle && !cfg.EnableQUICPool {
		// Without the pool every flow dials a connection of its own, which is
		// the opposite of one connection per path.
		return nil, fmt.Errorf("topology=%s requires the pooled QUIC connection", TopologySingle)
	}
	if err := resolveCodedRetry(&cfg.CodedRetry, cfg.CCAPI); err != nil {
		return nil, err
	}
	if err := resolveClassifier(&cfg.Classifier, cfg.Profile); err != nil {
		return nil, err
	}
	if err := cfg.CarrierShadow.resolve(); err != nil {
		return nil, err
	}
	if err := validateRecovery(&cfg.Recovery, cfg.CongestionScope, cfg.CodedRetry, cfg.Topology, cfg.TopologyFanOut, false); err != nil {
		return nil, err
	}
	if err := validateProfileBundle(cfg.Profile, cfg.CCAPI, cfg.Sched, cfg.CongestionScope, cfg.CodedRetry, cfg.Topology, cfg.Recovery, cfg.Classifier, false); err != nil {
		return nil, err
	}
	if cfg.Recovery == RecoveryCarrier {
		if err := cfg.CarrierRecovery.resolve(); err != nil {
			return nil, err
		}
	}
	if cfg.AdaptiveMinBytesSec == 0 {
		cfg.AdaptiveMinBytesSec = defaultAdaptiveMinBytesPerSec
	}
	if cfg.AdaptiveMaxBytesSec == 0 {
		cfg.AdaptiveMaxBytesSec = defaultAdaptiveMaxBytesPerSec
	}
	if cfg.AdaptiveMaxBytesSec < cfg.AdaptiveMinBytesSec {
		return nil, errors.New("adaptive maximum byte rate cannot be below its minimum")
	}
	if cfg.AggregateBytesPerSec == 0 && cfg.InteractiveReserveBytesPerSec != 0 {
		return nil, errors.New("interactive reserve requires an aggregate byte budget")
	}
	// The reserve is withheld from bulk traffic, so a reserve equal to the
	// whole budget leaves bulk not merely slow but unable to send a byte: the
	// budget has no bulk capacity to admit against and refuses every bulk
	// request outright. Require the reserve to leave something behind.
	if cfg.AggregateBytesPerSec != 0 && cfg.InteractiveReserveBytesPerSec >= cfg.AggregateBytesPerSec {
		return nil, errors.New("interactive reserve must leave bulk capacity below the aggregate byte budget")
	}
	// A caller may supply one budget shared by several clients, so that a
	// multi-provider process paces to the configured total instead of offering
	// that total once per provider. The chunk cap below is then measured
	// against the shared budget, which is the one these flows will admit
	// against.
	budget := cfg.Budget
	if budget == nil {
		budget = NewAggregateBudget(cfg.AggregateBytesPerSec, cfg.InteractiveReserveBytesPerSec)
		cfg.Budget = budget
	}
	// Before resolveMemoryLimits: the per-flow send budget is checked against
	// the chunk size, and the chunk that has to fit there is the corrected one.
	cfg.ChunkSize = chunkSizeForBudget(cfg.ChunkSize, budget)
	if cfg.FallbackDelay <= 0 {
		cfg.FallbackDelay = 300 * time.Millisecond
	}
	if cfg.FallbackGrace <= 0 {
		cfg.FallbackGrace = defaultFallbackGrace
	}
	if err := (flowWindows{
		stream: cfg.StreamReceiveWindow, connection: cfg.ConnectionReceiveWindow,
		maxStream: cfg.MaxStreamReceiveWindow, maxConnection: cfg.MaxConnectionReceiveWindow,
		maxStreams: cfg.MaxIncomingStreams,
	}).validate(); err != nil {
		return nil, err
	}
	memoryMode, err := ParseMemoryMode(string(cfg.Memory))
	if err != nil {
		return nil, err
	}
	cfg.Memory = memoryMode
	memoryLimits, sendMemory, receiveMemory, err := resolveMemoryLimits(cfg.MemoryLimits, cfg.ChunkSize, memoryMode)
	if err != nil {
		return nil, err
	}
	if cfg.TopologyFanOut > 1 && cfg.TopologyFanOut-1 > memoryLimits.maxBulkConnections {
		// The extra connections come from the bulk pool, whose size is the
		// profile's connection budget (one on iOS).
		return nil, fmt.Errorf("topology fan-out of %d connections exceeds the profile's %d secondary connections", cfg.TopologyFanOut, memoryLimits.maxBulkConnections)
	}
	// A misspelled class name fails here rather than matching nothing at
	// runtime, where it would be indistinguishable from a rule whose workload
	// never appeared.
	if err := cfg.Profile.ValidateHints(); err != nil {
		return nil, fmt.Errorf("client profile: %w", err)
	}
	client := &Client{
		pathPrincipal: newClientPathPrincipal(),
		flowMeta:      flowmeta.New(cfg.FlowMetadataSocket, cfg.FlowMetadataTimeout),
		cfg:           cfg, udpHealth: newUDPHealth(cfg.UDPFailureThreshold, cfg.UDPCooldown),
		credentials: cfg.Credentials, budget: budget,
		metrics: cfg.Metrics, sessionLimit: cfg.SessionLimit, pendingOpens: make(chan struct{}, cfg.MaxPendingOpens),
		sendMemory: sendMemory, receiveMemory: receiveMemory, memoryLimits: memoryLimits,
	}
	client.carrierShadow = newCarrierShadow(cfg.CarrierShadow, carrierShadowClient, cfg.Logger, cfg.Metrics)
	if cfg.Recovery == RecoveryCarrier {
		client.carriers = newCarrierManager(client, cfg.CarrierRecovery)
		client.carriers.joins.rtt = client.carrierRTT
	}
	client.checkSystemResume()
	return client, nil
}

func (c *Client) MemoryStats() MemoryStats {
	return MemoryStats{Send: c.sendMemory.Snapshot(), Receive: c.receiveMemory.Snapshot()}
}

func (c *Client) currentCredentials() identity.ClientCredentials {
	c.credentialsMu.RLock()
	defer c.credentialsMu.RUnlock()
	return c.credentials
}

// UpdateCredentials installs a renewed certificate for future handshakes.
// Trust domain, account, device, and public key are immutable: changing any of
// them requires importing a new profile and constructing a new client.
func (c *Client) UpdateCredentials(updated identity.ClientCredentials) error {
	if err := updated.Validate(time.Now()); err != nil {
		return fmt.Errorf("updated client identity: %w", err)
	}
	c.credentialsMu.Lock()
	defer c.credentialsMu.Unlock()
	current := c.credentials
	if updated.ProviderID != current.ProviderID || updated.GatewayID != current.GatewayID || updated.RootPin != current.RootPin {
		return errors.New("updated client identity changes the provider or gateway")
	}
	currentLeaf, err := x509.ParseCertificate(current.Certificate.Certificate[0])
	if err != nil {
		return fmt.Errorf("parse current device identity: %w", err)
	}
	updatedLeaf, err := x509.ParseCertificate(updated.Certificate.Certificate[0])
	if err != nil {
		return fmt.Errorf("parse updated device identity: %w", err)
	}
	currentPrincipal, err := identity.PrincipalFromCertificate(currentLeaf)
	if err != nil {
		return err
	}
	updatedPrincipal, err := identity.PrincipalFromCertificate(updatedLeaf)
	if err != nil {
		return err
	}
	if currentPrincipal.ProviderID != updatedPrincipal.ProviderID ||
		currentPrincipal.AccountID != updatedPrincipal.AccountID ||
		currentPrincipal.DeviceID != updatedPrincipal.DeviceID ||
		!currentPrincipal.PublicKey.Equal(updatedPrincipal.PublicKey) {
		return errors.New("updated client identity changes the device principal or key")
	}
	c.credentials = updated
	return nil
}

// observeLaneRTT records the round trip a newly dialed lane measured, which is
// what the adaptive fallback grace scales.
//
// It used to record how long the dial took. A fresh QUIC dial is a handshake
// and an authentication -- several round trips, more on a lossy path -- so the
// grace was sixteen times that, and with the default factor it sat at its
// thirty second ceiling after any cold dial: every request made while the
// pool was down waited half a minute for QUIC before taking a TCP lane that
// was already up. A pooled stream open, which takes no round trip at all,
// then wrote nearly zero, so the grace swung between its floor and its ceiling
// with whichever kind of dial happened last. A lane that measures no round
// trip leaves the previous measurement standing.
func (c *Client) observeLaneRTT(outer streamConn) {
	if rtt := transportRTT(outer); rtt > 0 {
		c.observedRTT.Store(int64(rtt))
	}
}

func (c *Client) fallbackGrace() time.Duration {
	base := c.cfg.FallbackGrace
	if base <= 0 {
		base = defaultFallbackGrace
	}
	// Adaptive: scale the QUIC preference window with the observed path RTT so
	// a high-RTT, multi-hop link gets a window long enough for its handshake,
	// while a fast single-hop link keeps the snappy default. base is the floor.
	if c.cfg.FallbackGraceRTTFactor > 0 {
		if rtt := time.Duration(c.observedRTT.Load()); rtt > 0 {
			adaptive := time.Duration(float64(rtt) * c.cfg.FallbackGraceRTTFactor)
			if adaptive > base {
				base = adaptive
			}
		}
	}
	if c.cfg.FallbackGraceMax > 0 && base > c.cfg.FallbackGraceMax {
		base = c.cfg.FallbackGraceMax
	}
	return base
}

func (c *Client) windows() flowWindows {
	w := flowWindows{
		stream: c.cfg.StreamReceiveWindow, connection: c.cfg.ConnectionReceiveWindow,
		maxStream: c.cfg.MaxStreamReceiveWindow, maxConnection: c.cfg.MaxConnectionReceiveWindow,
		maxStreams: c.cfg.MaxIncomingStreams, codedQueue: c.memoryLimits.eventQueue,
	}
	return w
}

func (c *Client) Serve(ctx context.Context) error {
	listener, err := ListenLocal(ctx, c.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen on local SOCKS5 address: %w", err)
	}
	return c.ServeListener(ctx, listener)
}

// ListenLocal binds a local SOCKS5 listener. Serve and any caller which binds
// ahead of ServeListener share it so both get identical socket options.
func ListenLocal(ctx context.Context, address string) (net.Listener, error) {
	lc := net.ListenConfig{KeepAlive: 30 * time.Second}
	return lc.Listen(ctx, "tcp", address)
}

// NewAggregateBudget builds one byte budget several clients can share, so a
// process running many clients paces to the configured total instead of
// offering that total once per client. A zero rate means unpaced.
func NewAggregateBudget(totalBytesPerSec, reserveBytesPerSec uint64) *limiter.Budget {
	return limiter.New(limiter.Config{
		TotalBytesPerSec: totalBytesPerSec, ReserveBytesPerSec: reserveBytesPerSec,
	})
}

// Metrics exposes aggregate counters for an optional operator endpoint.
func (c *Client) Metrics() *metrics.Registry { return c.metrics }

func (c *Client) admitPendingOpen() bool {
	if c.pendingOpens == nil {
		return true
	}
	select {
	case c.pendingOpens <- struct{}{}:
		return true
	default:
		return false
	}
}

func (c *Client) releasePendingOpen() {
	if c.pendingOpens != nil {
		<-c.pendingOpens
	}
}

// awaitPrewarm measures the path before the first flow is accepted, but waits
// for the measurement no longer than prewarmReadyWait.
//
// The measurement is worth waiting for while it is quick, which on a healthy
// path it is: a handshake and a hundred probe packets, about a second. On a path
// that is slow to answer it is not: the prewarm is bounded only by its own
// twenty second timeout, and while it ran the listener accepted nothing, so a
// browser's connections sat in the kernel backlog for all of it. Past the wait
// the prewarm carries on in the background and the flows that arrive share its
// handshake -- the pooled dial is single-flight -- rather than waiting for it.
func (c *Client) awaitPrewarm(ctx context.Context) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.prewarmPath(ctx)
	}()
	timer := time.NewTimer(prewarmReadyWait)
	defer timer.Stop()
	select {
	case <-done:
	case <-ctx.Done():
	case <-timer.C:
		c.cfg.Logger.Info("path prewarm still running; accepting flows", "waited", prewarmReadyWait)
	}
}

// prewarmReadyWait is how long the listener holds its first flow for the path
// measurement. It is a handful of round trips on the long paths this targets,
// which is what a healthy prewarm takes.
const prewarmReadyWait = 3 * time.Second

// ServeListener is primarily useful for tests and service managers which
// provide an already-bound socket. The listener is closed when the context is
// cancelled or the method returns.
func (c *Client) ServeListener(ctx context.Context, listener net.Listener) error {
	defer listener.Close()
	defer c.closeQUICPool()
	c.serving.Store(&ctx)

	// Readiness includes the first bounded path measurement. Starting it in a
	// background watcher made the first accepted flow race the prewarm and
	// usually become the traffic which discovered the path after all. Capture
	// the route first so the watcher can still detect a change which happens
	// during this measurement.
	uplink := c.observeUplink()
	c.awaitPrewarm(ctx)
	// A route can change during a long lossy handshake. Reconcile once before
	// publishing readiness; otherwise the listener accepts flows for up to one
	// polling interval using the pool and path model the prewarm just measured
	// on an uplink which is already gone.
	if current := c.observeUplink(); current.identity != "" {
		if uplink.identity != "" && current.identity != uplink.identity {
			c.cfg.Logger.Info("uplink changed during path prewarm", "from", uplink.identity, "to", current.identity)
			c.onUplinkChanged(ctx)
		}
		uplink = current
	}
	// A later change of uplink is a change of path, and nothing else will say so.
	go c.watchUplink(ctx, uplink)

	var wg sync.WaitGroup
	go func() {
		<-ctx.Done()
		_ = listener.Close()
	}()
	c.cfg.Logger.Info("local SOCKS5 listener ready", "address", listener.Addr().String(), "remote", c.cfg.RemoteAddr)
	for {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			if ctx.Err() != nil || errors.Is(acceptErr, net.ErrClosed) {
				wg.Wait()
				return nil
			}
			var temporary interface{ Temporary() bool }
			if errors.As(acceptErr, &temporary) && temporary.Temporary() {
				continue
			}
			return fmt.Errorf("accept local connection: %w", acceptErr)
		}
		if slot, admitted := c.sessionLimit.acquire(); admitted {
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer slot.release()
				c.handleLocal(ctx, conn)
			}()
		} else {
			// The client may still be waiting for the two-byte SOCKS greeting
			// response. A request-level reply starts with 0x05, 0x01 and is then
			// misread as "unsupported authentication method 0x01" by the mobile
			// packet engine. Send the protocol-level method rejection instead.
			_ = socks5.WriteMethodUnavailable(conn)
			_ = conn.Close()
			c.cfg.Logger.Debug("local session limit reached")
		}
	}
}

// closeQUICPool is called when the local agent stops. It is safe to call more
// than once and closes the packet socket owned by a locally-bound QUIC dial.
func (c *Client) closeQUICPool() {
	c.closeControlQUICPool("queqiao client pool reset")
	c.closeBulkQUICPool("queqiao bulk pool stopped")
}

func (c *Client) closeControlQUICPool(reason string) {
	if c.carriers != nil {
		c.carriers.resetPool(reason)
		return
	}
	c.quicMu.Lock()
	c.quicEpoch++
	generation, dial := c.quicGeneration, c.quicDial
	c.quicGeneration, c.quicDial = nil, nil
	c.quicMu.Unlock()
	if dial != nil {
		dial.cancel()
	}
	if generation != nil {
		generation.close(reason)
	}
}

func (c *Client) closeBulkQUICPool(reason string) {
	c.bulkMu.Lock()
	bulkConns := c.bulkConns
	for _, entry := range bulkConns {
		entry.stopIdleLocked()
	}
	c.bulkConns = nil
	c.bulkEpoch++
	for _, cancel := range c.bulkDials {
		cancel()
	}
	c.bulkDials = nil
	c.bulkMu.Unlock()
	for _, entry := range bulkConns {
		entry.close(reason)
	}
}

func (c *Client) handleLocal(ctx context.Context, inner net.Conn) {
	defer inner.Close()
	// This deadline bounds the local exchange only: reading a SOCKS request
	// from an application on loopback, which owes nothing to the network.
	//
	// It used to stay set across the remote flow open as well, and the two
	// have nothing in common but this line. Opening a flow takes as long as
	// the path does -- across the measured 42% erasure channel it took 11
	// seconds -- so a bound chosen for a loopback read expired while the flow
	// was being established, and the client closed the application's
	// connection after both ends had opened it successfully. The application
	// saw EOF from a flow that was working.
	_ = inner.SetDeadline(time.Now().Add(c.cfg.HandshakeTimeout))
	req, err := socks5.ReadRequest(inner, c.cfg.SOCKSAuth)
	if err != nil {
		c.cfg.Logger.Debug("SOCKS5 negotiation failed", "error", err)
		return
	}
	// The request is in hand, so nothing local is outstanding. What follows is
	// the network's business and is bounded by the flow open's own machinery.
	_ = inner.SetDeadline(time.Time{})
	if req.Command == socks5.CommandUDPAssociate {
		c.handleUDPAssociate(ctx, inner)
		return
	}
	if !c.admitPendingOpen() {
		_ = socks5.WriteReply(inner, socks5.ReplyGeneralFailure, nil)
		c.cfg.Logger.Warn("local pending-open limit reached")
		return
	}
	flowOpenStarted := time.Now()
	flow, err := c.openFlowWithRetries(ctx, req.Destination)
	c.releasePendingOpen()
	if err != nil {
		_ = socks5.WriteReply(inner, socks5.ReplyHostUnreachable, nil)
		c.cfg.Logger.Warn("remote flow open failed", "error", err)
		return
	}
	c.cfg.Logger.Debug("local flow opened", "transport", flow.kind, "duration", time.Since(flowOpenStarted))
	flowSession := newMultipathFlowWithMemory(ctx, inner, flow.sessionID, flow.flowID, c.cfg.ChunkSize, protocol.FlagAckUp, protocol.FlagAckDown, c.budget, c.metrics, c.cfg.Logger, c.memoryLimits, c.sendMemory, c.receiveMemory, c.classifierConfig())
	flowSession.stallWatchdogDisabled = c.disableStallWatchdogForTest
	flowSession.clock = c.flowClockForTest
	flowSession.limitTicker = c.flowLimitTickerForTest
	flowSession.memOwned = c.cfg.Memory == MemoryOwned
	flowSession.codedRetrySticky = c.cfg.CodedRetry == CodedRetrySticky
	flowSession.carrierShadow = c.carrierShadow
	flowSession.carrierRecovery = c.carriers != nil
	flowSession.wire = flow.fc.wire
	if c.flowStartedForTest != nil {
		c.flowStartedForTest(flowSession)
	}
	c.declareClass(ctx, inner, flowSession)
	flowSession.ackRanges.Store(true)
	flowSession.idleTimeout = c.cfg.FlowIdleTimeout
	flowSession.maxLifetime = c.cfg.FlowMaxLifetime
	flowSession.openAckPending = flow.openPending
	flowSession.openDeadline = flow.openDeadline
	if flow.openPending {
		flowSession.requireOpenConfirmation()
	}
	flowSession.tcpStriping.Store(flow.kind == TransportTCP && c.cfg.TCPFallbackLanes > 1)
	flowSession.reserveControlLane = flow.reserveControl
	flowSession.controlLaneShared = c.controlLaneShared
	if err := flowSession.addLane(&mpLane{
		id: flow.laneID, kind: flow.kind, fc: flow.fc,
		control: flow.reserveControl && flow.kind == TransportQUIC,
	}); err != nil {
		_ = flow.fc.Close()
		flowSession.closeAll()
		return
	}
	// Writing the reply is local again, so it is bounded again.
	_ = inner.SetDeadline(time.Now().Add(c.cfg.HandshakeTimeout))
	if err := socks5.WriteReply(inner, socks5.ReplySucceeded, nil); err != nil {
		flowSession.closeAll()
		return
	}
	_ = inner.SetDeadline(time.Time{})
	go c.manageLanes(ctx, flowSession, flow.sessionID, flow.flowID, flow.kind)
	c.metrics.FlowStarted()
	stats, err := flowSession.run(ctx)
	// A peer may close the last outer lane immediately after the application
	// bytes and FIN exchange complete. Both direction flags are the same
	// correctness proof used by the server tombstone path; classify a late
	// socket EOF as a completed logical flow rather than a transport failure.
	flowComplete := err == nil || (ctx.Err() == nil && flowSession.finSent.Load() && flowSession.remoteFinSeen.Load())
	c.metrics.FlowFinished(stats.BytesSent, stats.BytesRead, !flowComplete && err != nil && !errors.Is(err, context.Canceled))
	codedFrames, streamFrames := flowSession.dataSubstrates()
	substrate, hasCoded := flowSession.codedSubstrate()
	logFields := []any{"session_id", fmt.Sprintf("%x", flowSession.sessionID), "flow_id", flowSession.flowID,
		"transport", flow.kind, "bytes_up", stats.BytesSent, "bytes_down", stats.BytesRead,
		"duration", stats.Ended.Sub(stats.Started), "lane_bytes", stats.LaneBytes,
		// Where the payload went, which is what tells a flow that was coded
		// for its first second from one that was coded throughout.
		"data_coded", codedFrames, "data_stream", streamFrames,
		"coded_substrate", codedSubstrateFields(substrate, hasCoded),
		"class", classifier.Class(flowSession.class.Load())}
	logFields = append(logFields, flowSession.classLogFields()...)
	logFields = append(logFields, codedSubstrateLogFields(substrate, hasCoded)...)
	logFields = append(logFields, flowSession.replacementLogFields()...)
	if !flowComplete && err != nil && !errors.Is(err, context.Canceled) {
		c.cfg.Logger.Warn("local flow ended with error", append(logFields, "error", err)...)
		return
	}
	c.cfg.Logger.Info("local flow complete", logFields...)
}

type openedFlow struct {
	fc             *frameConn
	outer          streamConn
	sessionID      [16]byte
	flowID         uint64
	laneID         uint64
	kind           TransportKind
	openDeadline   time.Time
	openPending    bool
	reserveControl bool
	tcpStriping    bool
}

type authenticatedLane struct {
	fc             *frameConn
	outer          streamConn
	sessionID      [16]byte
	kind           TransportKind
	laneID         uint64
	reserveControl bool
	tcpStriping    bool
}

func (c *Client) openFlow(ctx context.Context, destination string) (*openedFlow, error) {
	// TLS has already authenticated the device when the first application frame
	// is sent, so OPEN never waits on a second security handshake.
	if !c.cfg.EnableQUICPool {
		return c.openInitialFlow(ctx, destination)
	}
	return c.openFlowMode(ctx, destination, false)
}

// openInitialFlow establishes a dedicated mutually authenticated connection
// and sends OPEN as its first application frame. AUTO preserves the normal UDP
// preference and prepares a delayed TCP standby behind the QUIC candidate.
func (c *Client) openInitialFlow(ctx context.Context, destination string) (*openedFlow, error) {
	payload, err := session.EncodeDestination(destination)
	if err != nil {
		return nil, err
	}
	if c.cfg.Transport == TransportTCP {
		return c.dialPipelinedCandidate(ctx, TransportTCP, payload)
	}
	if c.cfg.Transport == TransportQUIC {
		return c.dialPipelinedCandidate(ctx, TransportQUIC, payload)
	}
	if c.cfg.Transport != TransportAuto {
		return nil, fmt.Errorf("unsupported transport %q", c.cfg.Transport)
	}
	if !c.udpHealth.allow(time.Now()) {
		c.metrics.Fallback()
		return c.dialPipelinedCandidate(ctx, TransportTCP, payload)
	}
	return c.racePipelinedFlow(ctx, payload)
}

func (c *Client) dialPipelinedCandidate(ctx context.Context, kind TransportKind, payload []byte) (*openedFlow, error) {
	if c.dialPipelinedFlowForTest != nil {
		return c.dialPipelinedFlowForTest(ctx, kind, payload)
	}
	return c.dialPipelinedFlow(ctx, kind, payload)
}

func (c *Client) dialPipelinedFlow(ctx context.Context, kind TransportKind, payload []byte) (*openedFlow, error) {
	sessionID, err := session.NewSessionID()
	if err != nil {
		return nil, err
	}
	flowID, err := randomFlowID()
	if err != nil {
		return nil, err
	}
	lane, err := c.dialLaneMode(ctx, kind, sessionID, 0, false)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*openedFlow, error) {
		_ = lane.fc.Close()
		return nil, err
	}
	openDeadline, finishHandshake := bindHandshake(ctx, lane.outer, handshakeBound(lane.outer, c.cfg.HandshakeTimeout))
	defer finishHandshake()
	if err := lane.fc.Write(protocol.Frame{
		Header:  protocol.Header{Version: protocol.Version, Type: protocol.TypeOpen, SessionID: sessionID, FlowID: flowID, Class: protocol.ClassNew},
		Payload: payload,
	}); err != nil {
		return fail(fmt.Errorf("send pipelined flow open: %w", err))
	}
	if !c.cfg.WaitForOpenAcknowledgement {
		if err := finishHandshake(); err != nil {
			_ = lane.fc.Close()
			return nil, err
		}
		return &openedFlow{
			fc: lane.fc, outer: lane.outer, sessionID: sessionID, flowID: flowID,
			laneID: lane.laneID, kind: lane.kind, openPending: true, openDeadline: openDeadline,
			tcpStriping: kind == TransportTCP && c.cfg.TCPFallbackLanes > 1,
		}, nil
	}
	openAck, err := lane.fc.Read()
	if err != nil {
		return fail(fmt.Errorf("read pipelined flow acknowledgement: %w", err))
	}
	if openAck.Header.SessionID != sessionID || openAck.Header.FlowID != flowID {
		return fail(peerResponse(errors.New("pipelined flow acknowledgement identity mismatch")))
	}
	if openAck.Header.Type == protocol.TypeReset {
		return fail(peerResponse(errDestinationUnavailable))
	}
	if openAck.Header.Type != protocol.TypeOpenOK || len(openAck.Payload) != 0 {
		return fail(peerResponse(errors.New("invalid pipelined flow acknowledgement")))
	}
	if err := finishHandshake(); err != nil {
		_ = lane.fc.Close()
		return nil, err
	}
	return &openedFlow{
		fc: lane.fc, outer: lane.outer, sessionID: sessionID, flowID: flowID,
		laneID: lane.laneID, kind: lane.kind,
		tcpStriping: kind == TransportTCP && c.cfg.TCPFallbackLanes > 1,
	}, nil
}

func (c *Client) racePipelinedFlow(ctx context.Context, payload []byte) (*openedFlow, error) {
	raceCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	quicResult := make(chan openedFlowResult, 1)
	go func() {
		flow, err := c.dialPipelinedCandidate(raceCtx, TransportQUIC, payload)
		quicResult <- openedFlowResult{flow: flow, err: err}
	}()
	timer := time.NewTimer(c.cfg.FallbackDelay)
	defer timer.Stop()
	select {
	case result := <-quicResult:
		quicEvidence := classifyQUICPathEvidence(result.err)
		if quicEvidence == quicPathAvailable {
			// A peer response proves the QUIC path worked even when the
			// destination or protocol operation itself was refused.
			c.udpHealth.observe(quicEvidence, time.Now())
			return result.flow, result.err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		tcpFlow, tcpErr := c.dialPipelinedCandidate(ctx, TransportTCP, payload)
		tcpEvidence := classifyQUICPathEvidence(tcpErr)
		c.observeUDPPath(differentialQUICPathEvidence(quicEvidence, tcpEvidence), result.err)
		c.metrics.Fallback()
		if tcpEvidence != quicPathAvailable {
			c.reportEndpointTransportRaceFailure(result.err, tcpErr)
		}
		return tcpFlow, tcpErr
	case <-timer.C:
	case <-ctx.Done():
		closeLateFlow(quicResult)
		return nil, ctx.Err()
	}
	tcpResult := make(chan openedFlowResult, 1)
	go func() {
		flow, err := c.dialPipelinedCandidate(raceCtx, TransportTCP, payload)
		tcpResult <- openedFlowResult{flow: flow, err: err}
	}()
	var quicErr, tcpErr error
	var tcpReady *openedFlow
	var standbyTimer *time.Timer
	var standbyC <-chan time.Time
	defer func() {
		if standbyTimer != nil {
			standbyTimer.Stop()
		}
	}()
	quicEvidence := quicPathNeutral
	for quicResult != nil || tcpResult != nil {
		select {
		case result := <-quicResult:
			quicResult = nil
			quicEvidence = classifyQUICPathEvidence(result.err)
			if quicEvidence == quicPathAvailable {
				c.udpHealth.observe(quicEvidence, time.Now())
				cancel()
				closeOpenedFlow(tcpReady)
				closeLateFlow(tcpResult)
				return result.flow, result.err
			}
			quicErr = result.err
			if tcpReady != nil {
				c.observeUDPPath(differentialQUICPathEvidence(quicEvidence, quicPathAvailable), quicErr)
				c.metrics.Fallback()
				cancel()
				return tcpReady, nil
			}
		case result := <-tcpResult:
			tcpResult = nil
			tcpEvidence := classifyQUICPathEvidence(result.err)
			if tcpEvidence == quicPathAvailable {
				// TCP is a warm standby, not an equal race winner. A
				// still-pending QUIC handshake has said nothing about UDP
				// reachability, and on the target path TCP can authenticate
				// first yet carry bulk data a thousand times more slowly.
				// Keep the ready TCP flow bounded by the QUIC dial's own
				// timeout and commit it only after QUIC explicitly fails.
				if result.err == nil && quicResult != nil {
					tcpReady = result.flow
					standbyTimer = time.NewTimer(c.fallbackGrace())
					standbyC = standbyTimer.C
					continue
				}
				c.observeUDPPath(differentialQUICPathEvidence(quicEvidence, tcpEvidence), quicErr)
				c.metrics.Fallback()
				cancel()
				closeLateFlow(quicResult)
				return result.flow, result.err
			}
			tcpErr = result.err
		case <-standbyC:
			// The preference window is an application-latency bound, not
			// evidence that UDP is blocked. This cold, unpooled flow cannot
			// reuse a late connection, so retire its QUIC candidate without
			// changing endpoint health.
			standbyC = nil
			c.metrics.Fallback()
			c.cfg.Logger.Info("QUIC preference window elapsed; using TCP without penalizing UDP health",
				"endpoint", c.cfg.RemoteAddr, "grace", c.fallbackGrace())
			cancel()
			closeLateFlow(quicResult)
			return tcpReady, nil
		case <-ctx.Done():
			closeOpenedFlow(tcpReady)
			closeLateFlow(quicResult)
			closeLateFlow(tcpResult)
			return nil, ctx.Err()
		}
	}
	c.reportEndpointTransportRaceFailure(quicErr, tcpErr)
	return nil, fmt.Errorf("QUIC failed (%v); TCP fallback failed (%v)", quicErr, tcpErr)
}

type openedFlowResult struct {
	flow *openedFlow
	err  error
}

// observeUDPPath keeps the existing health state and makes its operational
// meaning explicit. A negative observation is only produced in AUTO after
// QUIC explicitly fails and TCP reaches the same endpoint. A merely pending
// QUIC handshake is neutral: transport setup latency is not a throughput or
// reachability verdict. TCP preserves correctness, but it is a degraded path
// on the high-RTT links this transport targets and must not be silent.
func (c *Client) observeUDPPath(evidence quicPathEvidence, quicErr error) {
	if c.udpHealth != nil {
		c.udpHealth.observe(evidence, time.Now())
	}
	if evidence != quicPathUnavailable {
		return
	}
	if c.metrics != nil {
		c.metrics.UDPPathUnavailable()
	}
	if c.cfg.Logger == nil {
		return
	}
	fields := []any{
		"endpoint", c.cfg.RemoteAddr,
		"fallback", TransportTCP,
	}
	if quicErr != nil {
		fields = append(fields, "quic_error", quicErr)
	}
	c.cfg.Logger.Warn("UDP path explicitly failed; TCP fallback is degraded", fields...)
}

const transientUDPSendLogInterval = 5 * time.Second

// hopDialConfig builds the port-hopping configuration for this client's QUIC
// dials from ClientConfig. A zero HopPortCount returns a zero hopDialConfig,
// which disables port hopping in dialQUICConnection. All dials share one
// HopWalk so port selection persists across connection attempts.
func (c *Client) hopDialConfig() hopDialConfig {
	if c.cfg.HopPortCount < 2 {
		return hopDialConfig{}
	}
	c.hopWalkOnce.Do(func() {
		c.hopWalk = portmux.NewHopWalk(c.cfg.HopPortCount)
	})
	return hopDialConfig{
		portCount:  c.cfg.HopPortCount,
		providerID: c.cfg.Credentials.ProviderID,
		walk:       c.hopWalk,
		metrics:    c.cfg.Metrics,
		logger:     c.cfg.Logger,
	}
}

func (c *Client) observeTransientUDPSendFailure(err error) {
	if c.metrics != nil {
		c.metrics.TransientUDPSendError()
	}
	if c.cfg.Logger == nil {
		return
	}
	now := time.Now()
	previous := c.transientUDPLogNS.Load()
	if previous != 0 && now.Sub(time.Unix(0, previous)) < transientUDPSendLogInterval {
		return
	}
	if !c.transientUDPLogNS.CompareAndSwap(previous, now.UnixNano()) {
		return
	}
	c.cfg.Logger.Warn("transient UDP send failure treated as packet loss",
		"endpoint", c.cfg.RemoteAddr, "error", err)
}

// reportEndpointTransportRaceFailure is the complement of observeUDPPath: TCP
// did not establish a usable control path either, so this is an endpoint-wide
// failure rather than evidence against UDP alone.
func (c *Client) reportEndpointTransportRaceFailure(quicErr, tcpErr error) {
	if c.metrics != nil {
		c.metrics.EndpointTransportRaceFailure()
	}
	if c.cfg.Logger != nil {
		c.cfg.Logger.Warn("configured endpoint failed on both transports",
			"endpoint", c.cfg.RemoteAddr,
			"quic_error", quicErr,
			"tcp_error", tcpErr,
		)
	}
}

func closeLateFlow(ch <-chan openedFlowResult) {
	if ch == nil {
		return
	}
	go func() {
		result := <-ch
		closeOpenedFlow(result.flow)
	}()
}

func closeOpenedFlow(flow *openedFlow) {
	if flow != nil && flow.fc != nil {
		_ = flow.fc.Close()
	}
}

// errDestinationUnavailable is the peer saying it could not reach the
// destination. It is the answer to the application's question, not a failure
// to ask it, so it is never retried.
var errDestinationUnavailable = errors.New("remote destination unavailable")

// flowOpenAttempts is how many times a flow open is tried before the
// application is told the destination is unreachable.
//
// On a path that erases 42% of packets an attempt is sometimes simply lost --
// a handshake packet goes missing and the probe timeouts that would recover it
// run past the bound. Reporting that as an unreachable destination is a lie
// about the destination, and the application's own retry is a fresh TCP
// connection and a fresh SOCKS negotiation for something this layer could have
// tried again itself.
const flowOpenAttempts = 3

// flowOpenRetryDelay uses equal jitter: every retry waits at least half of an
// exponentially growing window, while concurrent callers spread across the
// other half instead of forming another synchronized connection wave.
func flowOpenRetryDelay(failedAttempt int) time.Duration {
	if failedAttempt < 1 {
		failedAttempt = 1
	}
	window := flowOpenRetryBaseDelay << min(failedAttempt-1, 4)
	half := window / 2
	return half + randomDuration(half)
}

func (c *Client) waitBeforeFlowOpenRetry(ctx context.Context, failedAttempt int) error {
	delay := flowOpenRetryDelay(failedAttempt)
	if c.flowOpenRetryDelayForTest != nil {
		delay = c.flowOpenRetryDelayForTest(failedAttempt)
	}
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// openFlowWithRetries asks again when the path lost the asking.
//
// Only a transport failure is retried. A peer that answered -- with a reset,
// because the destination refused or does not exist -- has told the
// application something true, and asking again would only delay it.
func (c *Client) openFlowWithRetries(ctx context.Context, destination string) (*openedFlow, error) {
	var err error
	for attempt := 1; attempt <= flowOpenAttempts; attempt++ {
		var flow *openedFlow
		flow, err = c.openOnce(ctx, destination)
		if err == nil {
			if attempt > 1 {
				c.cfg.Logger.Debug("flow opened after a lost attempt", "attempts", attempt)
			}
			return flow, nil
		}
		if peerResponded(err) || ctx.Err() != nil {
			return nil, err
		}
		c.cfg.Logger.Debug("flow open attempt failed", "attempt", attempt, "error", err)
		if attempt < flowOpenAttempts {
			if waitErr := c.waitBeforeFlowOpenRetry(ctx, attempt); waitErr != nil {
				return nil, waitErr
			}
		}
	}
	return nil, err
}

// openOnce is one attempt, indirected so a test can stand in for the network.
func (c *Client) openOnce(ctx context.Context, destination string) (*openedFlow, error) {
	if c.openFlowForTest != nil {
		return c.openFlowForTest()
	}
	return c.openFlow(ctx, destination)
}

func (c *Client) openFlowMode(ctx context.Context, destination string, _ bool) (*openedFlow, error) {
	payload, err := session.EncodeDestination(destination)
	if err != nil {
		return nil, err
	}
	var (
		lane            *authenticatedLane
		openDeadline    time.Time
		finishHandshake func() error
	)
	fail := func(err error) (*openedFlow, error) {
		_ = lane.fc.Close()
		return nil, err
	}
	for {
		lane, err = c.chooseAuthenticatedLane(ctx)
		if err != nil {
			return nil, err
		}
		openDeadline, finishHandshake = bindHandshake(ctx, lane.outer, handshakeBound(lane.outer, c.cfg.HandshakeTimeout))
		pooled, ok := lane.outer.(*controlPoolStreamConn)
		if !ok || pooled.trackOpen(openDeadline, protocol.HeaderSize+len(payload)) {
			break
		}
		_ = finishHandshake()
		if c.carriers == nil || ctx.Err() != nil {
			return fail(errPoolRetired)
		}
		// recovery=carrier: the carrier became SUSPECT, or a sibling
		// started rebinding onto it, after the borrow. Nothing was sent on
		// the stream; give it back and wait for admission again, within
		// the request's own deadline.
		_ = lane.fc.Close()
	}
	defer finishHandshake()
	flowID, err := randomFlowID()
	if err != nil {
		return fail(err)
	}
	openFlags := uint16(0)
	if lane.reserveControl {
		openFlags |= protocol.FlagReserveControl
	}
	if err := lane.fc.Write(protocol.Frame{
		Header:  protocol.Header{Version: protocol.Version, Type: protocol.TypeOpen, Flags: openFlags, SessionID: lane.sessionID, FlowID: flowID, Class: protocol.ClassNew},
		Payload: payload,
	}); err != nil {
		return fail(fmt.Errorf("send flow open: %w", err))
	}
	if !c.cfg.WaitForOpenAcknowledgement {
		if err := finishHandshake(); err != nil {
			_ = lane.fc.Close()
			return nil, err
		}
		return &openedFlow{
			fc: lane.fc, outer: lane.outer, sessionID: lane.sessionID, flowID: flowID,
			laneID: lane.laneID, kind: lane.kind, openPending: true, openDeadline: openDeadline, reserveControl: lane.reserveControl,
			tcpStriping: lane.tcpStriping,
		}, nil
	}
	response, err := lane.fc.Read()
	if err != nil {
		return fail(fmt.Errorf("read flow open acknowledgement: %w", err))
	}
	if response.Header.SessionID != lane.sessionID || response.Header.FlowID != flowID {
		return fail(peerResponse(errors.New("flow open acknowledgement identity mismatch")))
	}
	if response.Header.Type == protocol.TypeReset {
		return fail(peerResponse(errDestinationUnavailable))
	}
	if response.Header.Type != protocol.TypeOpenOK || len(response.Payload) != 0 {
		return fail(peerResponse(errors.New("invalid flow open acknowledgement")))
	}
	if err := finishHandshake(); err != nil {
		_ = lane.fc.Close()
		return nil, err
	}
	return &openedFlow{
		fc: lane.fc, outer: lane.outer, sessionID: lane.sessionID, flowID: flowID,
		laneID: lane.laneID, kind: lane.kind, reserveControl: lane.reserveControl,
		tcpStriping: lane.tcpStriping,
	}, nil
}

func resetCode(payload []byte) session.ResetCode {
	if len(payload) == 0 {
		return 0
	}
	return session.ResetCode(payload[0])
}

func encodeLaneID(laneID uint64) []byte {
	var payload [8]byte
	binary.BigEndian.PutUint64(payload[:], laneID)
	return payload[:]
}

func encodeLaneReplacement(laneID, replacedLaneID uint64) []byte {
	var payload [16]byte
	binary.BigEndian.PutUint64(payload[:8], laneID)
	binary.BigEndian.PutUint64(payload[8:], replacedLaneID)
	return payload[:]
}

// testClientWires is nil in production. Package tests set it to replay
// end-to-end scenarios with clients that offer only some versions.
var testClientWires atomic.Pointer[[]byte]

// pinnedWireKey carries the wire version of the flow a dial is for.
type pinnedWireKey struct{}

// errPinnedWireMismatch is a lane whose connection negotiated a wire version
// other than the one its flow was opened on.
var errPinnedWireMismatch = errors.New("lane negotiated a different wire version from its flow")

// withPinnedWire marks ctx as dialing for a flow on wire version wire. Zero
// leaves it unpinned.
func withPinnedWire(ctx context.Context, wire byte) context.Context {
	if wire == 0 {
		return ctx
	}
	return context.WithValue(ctx, pinnedWireKey{}, wire)
}

func pinnedWire(ctx context.Context) (byte, bool) {
	wire, ok := ctx.Value(pinnedWireKey{}).(byte)
	return wire, ok
}

// dialWires is what a dedicated dial offers: the flow's version alone when it
// is for an existing flow, or every configured version for a new one. Offering
// only the pinned version is what keeps a flow from straddling two versions,
// and it is the gateway that would refuse the JOIN otherwise.
func (c *Client) dialWires(ctx context.Context) []byte {
	if wire, ok := pinnedWire(ctx); ok {
		return []byte{wire}
	}
	return c.cfg.WireVersions
}

func checkPinnedWire(ctx context.Context, fc *frameConn) error {
	if wire, ok := pinnedWire(ctx); ok && fc.wire != wire {
		return fmt.Errorf("%w: flow speaks %d, connection %d", errPinnedWireMismatch, wire, fc.wire)
	}
	return nil
}

func (c *Client) dialAuthenticatedLane(ctx context.Context, kind TransportKind) (*authenticatedLane, error) {
	sessionID, err := session.NewSessionID()
	if err != nil {
		return nil, err
	}
	return c.dialLane(ctx, kind, sessionID, 0)
}

func (c *Client) dialJoinLane(ctx context.Context, kind TransportKind, sessionID [16]byte, laneID uint64) (*authenticatedLane, error) {
	return c.dialLaneMode(ctx, kind, sessionID, laneID, false)
}

func (c *Client) dialLane(ctx context.Context, kind TransportKind, sessionID [16]byte, laneID uint64) (*authenticatedLane, error) {
	return c.dialLaneMode(ctx, kind, sessionID, laneID, c.cfg.EnableQUICPool)
}

// dialLaneMode uses the shared QUIC stream pool only for a flow's initial
// control stream. Additional lanes are independent QUIC connections: they
// provide true bulk capacity and independent loss paths, while the pooled
// control stream remains available for short/interactive traffic.
func (c *Client) dialLaneMode(ctx context.Context, kind TransportKind, sessionID [16]byte, laneID uint64, pooled bool) (*authenticatedLane, error) {
	dialStarted := time.Now()
	var outer streamConn
	var err error
	reserveControl := false
	switch kind {
	case TransportTCP:
		outer, err = dialTCP(ctx, c.cfg.RemoteAddr, c.currentCredentials(), c.dialWires(ctx), c.cfg.DialTimeout, c.cfg.LocalAddress, c.cfg.SocketControl)
	case TransportQUIC:
		ccfg := c.pooledCongestionConfig()
		if pooled {
			outer, err = c.dialPooledQUICLane(ctx, ccfg)
			reserveControl = true
		} else {
			outer, err = dialQUIC(ctx, c.cfg.RemoteAddr, c.currentCredentials(), c.dialWires(ctx), c.cfg.DialTimeout, c.cfg.LocalAddress, c.cfg.SocketControl, c.observeTransientUDPSendFailure, ccfg, c.windows(), c.hopDialConfig())
		}
	default:
		return nil, fmt.Errorf("cannot dial transport %q", kind)
	}
	if err != nil {
		return nil, transportError(kind, err)
	}
	outerReady := time.Now()
	c.observeLaneRTT(outer)
	_ = outer.SetDeadline(time.Now().Add(handshakeBound(outer, c.cfg.HandshakeTimeout)))
	fc := newFrameConnLimited(outer, c.memoryLimits.frameReadBuffer, c.memoryLimits.eventQueue)
	fc.setPacketsOnStream(c.cfg.UDPOnStream)
	if err := checkPinnedWire(ctx, fc); err != nil {
		// Only a pooled connection, negotiated before this flow pinned its
		// version, can disagree; a dedicated dial offered nothing else.
		_ = fc.Close()
		return nil, transportError(kind, err)
	}
	_ = outer.SetDeadline(time.Time{})
	c.cfg.Logger.Debug("outer lane authenticated", "transport", kind, "wire", fc.wire, "dial_duration", outerReady.Sub(dialStarted), "pooled", pooled)
	return &authenticatedLane{
		fc: fc, outer: outer, sessionID: sessionID, kind: kind, laneID: laneID,
		reserveControl: reserveControl,
		tcpStriping:    kind == TransportTCP && c.cfg.TCPFallbackLanes > 1,
	}, nil
}

// carrierAdmits rechecks, at OPEN admission, what the borrow checked when it
// began: under recovery=carrier the carrier may have become SUSPECT, or
// flows may be waiting to rebind onto it, while the borrow waited for proof
// or stream credit. Nothing has been written to the stream yet.
func (c *Client) carrierAdmits(ctx context.Context, g *controlQUICGeneration) bool {
	if c.carriers == nil {
		return true
	}
	return c.carriers.accepting(g) && (isCarrierRebind(ctx) || !c.carriers.openGated(g))
}

// pooledCongestionConfig is the controller configuration of every QUIC
// connection this client dials.
func (c *Client) pooledCongestionConfig() congestionConfig {
	return congestionConfig{
		hierarchicalPath: c.cfg.Profile.HierarchicalPath,
		discoverGrouping: c.cfg.Profile.DiscoverGrouping,
		kind:             c.cfg.Congestion, brutalBytesPerSecond: c.cfg.BrutalBytesPerSec,
		adaptiveMinBytesPerSec: c.cfg.AdaptiveMinBytesSec, adaptiveMaxBytesPerSec: c.cfg.AdaptiveMaxBytesSec,
		ccAPI: c.cfg.CCAPI, sched: c.cfg.Sched, scope: c.cfg.CongestionScope, principal: c.pathPrincipalNow, generation: c.uplinkGeneration.Load,
	}
}

// dialPooledQUICLane opens a stream on the current shared QUIC generation.
// Connection creation is singleflight, while stream opens are concurrent:
// after an outage one handshake rebuilds the pool and every surviving logical
// flow opens its own replacement stream on it.
func (c *Client) dialPooledQUICLane(ctx context.Context, ccfg congestionConfig) (streamConn, error) {
	dialCtx := ctx
	var cancel context.CancelFunc
	if c.cfg.DialTimeout > 0 {
		dialCtx, cancel = context.WithTimeout(ctx, c.cfg.DialTimeout)
		defer cancel()
	}
	// Proof can finish after pool rotation. Retry only the unsent borrow,
	// sharing the original dial deadline and the pool's singleflight dial.
	var generation *controlQUICGeneration
	var stream *quic.Stream
	var proofStarted time.Time
	var proofEpoch uint64
	for {
		var err error
		generation, err = c.acquireControlQUICGeneration(dialCtx, ccfg)
		if err != nil {
			return nil, err
		}
		if err = c.verifyControlPath(dialCtx, generation); err != nil {
			generation.releaseBorrow()
			if errors.Is(context.Cause(generation.borrowing), errPoolRetired) && dialCtx.Err() == nil {
				continue
			}
			return nil, err
		}
		if err = dialCtx.Err(); err != nil {
			generation.releaseBorrow()
			return nil, err
		}
		if !c.currentControlGeneration(generation) {
			generation.releaseBorrow()
			continue
		}
		// Use the start time so delayed buffered evidence cannot revive a
		// path. Waiting for stream credit can outlast a second rotation.
		generation.probeMu.Lock()
		proofStarted, proofEpoch = time.Now(), generation.proofEpoch
		generation.probeMu.Unlock()
		stream, err = generation.openStreamForBorrow(dialCtx)
		if err != nil {
			generation.releaseBorrow()
			if errors.Is(context.Cause(generation.borrowing), errPoolRetired) && dialCtx.Err() == nil {
				continue
			}
			if generation.conn.Context().Err() != nil {
				c.retireControlQUICGeneration(generation, "queqiao pooled connection failed")
			}
			return nil, err
		}
		if dialCtx.Err() == nil && c.currentControlGeneration(generation) && c.carrierAdmits(dialCtx, generation) {
			break
		}
		// QUIC has assigned a stream ID but no application bytes or OPEN
		// have been handed to the stream. Discard both directions.
		stream.CancelRead(0)
		stream.CancelWrite(0)
		generation.releaseBorrow()
	}
	// Track how many flows share the control connection. Bulk isolation is
	// only worth its cost when there is something to protect.
	c.quicPoolActive.Add(1)
	generation.flows.Add(1)
	outer := &controlPoolStreamConn{
		quicStreamConn: &quicStreamConn{stream: stream, conn: generation.conn, controller: generation.controller, closeConn: false, bulk: connBulkPath(generation.conn, c.memoryLimits.eventQueue)},
		owner:          c, generation: generation,
		proofStarted: proofStarted, proofEpoch: proofEpoch,
	}
	return outer, nil
}

// Only stream-credit exhaustion needs an interruptible wait. The usual
// borrow allocates its stream immediately without an extra context.
func (g *controlQUICGeneration) openStreamForBorrow(ctx context.Context) (*quic.Stream, error) {
	stream, err := g.conn.OpenStream()
	if !errors.Is(err, &quic.StreamLimitReachedError{}) {
		return stream, err
	}
	wait, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(g.borrowing, cancel)
	defer stop()
	return g.conn.OpenStreamSync(wait)
}

func (c *Client) currentControlGeneration(g *controlQUICGeneration) bool {
	c.quicMu.Lock()
	defer c.quicMu.Unlock()
	return c.quicGeneration == g
}

func (c *Client) acquireControlQUICGeneration(ctx context.Context, ccfg congestionConfig) (*controlQUICGeneration, error) {
	for {
		// Never create a client-owned background dial on behalf of work that is
		// already gone. This also closes the shutdown race where a waiter wakes
		// after its old epoch was superseded and would otherwise start one last
		// connection before noticing cancellation below.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.checkSystemResume()
		c.quicMu.Lock()
		if generation := c.quicGeneration; generation != nil && generation.conn.Context().Err() == nil && c.carriers != nil {
			// Under recovery=carrier the carrier manager judges the carrier
			// on its transport evidence (§10.2), not on packet counts. A
			// SUSPECT carrier takes no new flows, and while flows wait to be
			// rebound onto a carrier a new OPEN does not take a stream slot
			// one of them needs (§10.3 step 2); a rebinding JOIN does.
			rebind := isCarrierRebind(ctx)
			if c.carriers.accepting(generation) && (rebind || !c.carriers.openGated(generation)) {
				generation.borrowMu.Lock()
				generation.borrowers++
				generation.borrowMu.Unlock()
				c.quicMu.Unlock()
				return generation, nil
			}
			wait := c.carriers.changes()
			c.quicMu.Unlock()
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("%w: %w", errCarrierAdmissionWait, ctx.Err())
			case <-wait:
			case <-time.After(c.carriers.cfg.Interval):
				// Rebinding counts change without a carrier transition.
			}
			continue
		}
		if generation := c.quicGeneration; generation != nil && generation.conn.Context().Err() == nil {
			if !generation.liveness.silent(time.Now()) {
				generation.borrowMu.Lock()
				generation.borrowers++
				generation.borrowMu.Unlock()
				c.quicMu.Unlock()
				return generation, nil
			}
			// Sending and hearing nothing for several round trips: open this
			// flow, and every one after it, on a fresh connection instead of
			// waiting out QUIC's idle timeout on one the path has abandoned.
			c.quicMu.Unlock()
			c.supersedeSilentGeneration(generation, nil)
			continue
		}
		stale := c.quicGeneration
		attempt := c.quicDial
		if attempt == nil && c.carriers != nil {
			// Every dial round is charged to the path's attempt history; a
			// round for flows waiting to be rebound is also capped (§10.2).
			if ok, retry := c.carriers.admitDial(isCarrierRebind(ctx)); !ok {
				wait := c.carriers.changes()
				c.quicMu.Unlock()
				var timer <-chan time.Time
				if retry > 0 {
					timer = time.After(retry)
				}
				select {
				case <-ctx.Done():
					return nil, fmt.Errorf("%w: %w", errCarrierAdmissionWait, ctx.Err())
				case <-wait:
				case <-timer:
				}
				continue
			}
		}
		c.quicGeneration = nil
		if attempt == nil {
			c.quicEpoch++
			dialCtx, cancel := context.WithCancel(context.Background())
			attempt = &controlQUICDial{epoch: c.quicEpoch, done: make(chan struct{}), cancel: cancel}
			c.quicDial = attempt
			go c.runControlQUICDial(dialCtx, attempt, ccfg)
		}
		c.quicMu.Unlock()
		if stale != nil {
			stale.close("queqiao stale pooled connection")
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-attempt.done:
		}
		if attempt.superseded {
			continue
		}
		if attempt.err != nil {
			return nil, attempt.err
		}
		// A path reset can supersede an in-flight dial. Its waiters retry against
		// the new epoch instead of inheriting a connection bound to the old path.
		// Recheck suspend time too: the waiter may have slept while dialing.
	}
}

// dialControlGeneration dials one pooled connection offering wires. Under
// recovery=carrier a standby is handed to the carrier manager at once; a
// pooled generation is handed to it when it is installed. Otherwise the
// generation watches its own liveness.
func (c *Client) dialControlGeneration(ctx context.Context, id uint64, ccfg congestionConfig, wires []byte, standby bool) (*controlQUICGeneration, error) {
	windows, credit := c.reservePreferredWindows()
	conn, packet, err := dialQUICConnection(ctx, c.cfg.RemoteAddr, c.currentCredentials(), wires, c.cfg.DialTimeout, c.cfg.LocalAddress, c.cfg.SocketControl, c.observeTransientUDPSendFailure, windows, c.hopDialConfig())
	if err != nil {
		credit.release()
		return nil, err
	}
	// The connection's window is fixed at dial; its credit returns to the
	// ledger only when it ends.
	credit.bind(conn.Context())
	if id == 0 {
		id = carrierIDs.Add(1) | standbyCarrierIDBit
	}
	borrowing, stopBorrowing := context.WithCancelCause(conn.Context())
	generation := &controlQUICGeneration{borrowing: borrowing, stopBorrowing: stopBorrowing,
		id: id, conn: conn, packet: packet, verified: time.Now(),
		controller: configureQUICController(conn, ccfg),
		lossPath:   pathModelOf(conn),
	}
	switch {
	case c.carriers != nil:
		// Managed state exists before any borrower can see the generation;
		// a standby is sampled from now, a pooled generation once it is
		// installed.
		c.carriers.prepare(generation, standby)
		if standby {
			c.carriers.watch(generation)
		}
	default:
		go generation.watchLiveness(func(g *controlQUICGeneration) { c.supersedeSilentGeneration(g, &ccfg) })
	}
	return generation, nil
}

// carrierIDs numbers standby generations, which are dialled outside the
// pool's epochs; standbyCarrierIDBit keeps their IDs apart from epochs.
var carrierIDs atomic.Uint64

const standbyCarrierIDBit = 1 << 62

func (c *Client) runControlQUICDial(ctx context.Context, attempt *controlQUICDial, ccfg congestionConfig) {
	wires := c.cfg.WireVersions
	if c.carriers != nil {
		wires = c.carriers.dialWires()
	}
	generation, err := c.dialControlGeneration(ctx, attempt.epoch, ccfg, wires, false)

	c.quicMu.Lock()
	current := c.quicDial == attempt && c.quicEpoch == attempt.epoch
	if current {
		c.quicDial = nil
		if err == nil {
			c.quicGeneration = generation
			attempt.generation = generation
		} else {
			attempt.err = err
		}
	}
	c.quicMu.Unlock()
	if current && generation != nil && c.carriers != nil {
		c.carriers.watch(generation)
	}
	if !current && generation != nil {
		generation.close("queqiao superseded pooled connection")
	}
	if !current {
		attempt.superseded = true
	}
	close(attempt.done)
}

// supersedeSilentGeneration stops opening flows on a pooled connection that has
// stopped answering. With a congestion configuration it also dials the
// replacement immediately, so the next flow finds one ready rather than paying
// a handshake on top of the outage.
func (c *Client) supersedeSilentGeneration(generation *controlQUICGeneration, ccfg *congestionConfig) {
	c.quicMu.Lock()
	current := c.quicGeneration == generation
	if current {
		c.quicGeneration = nil
	}
	c.quicMu.Unlock()
	if !current {
		return
	}
	c.cfg.Logger.Warn("pooled QUIC connection stopped answering; dialing a fresh one",
		"generation", generation.id)
	generation.stopBorrowing(errPoolRetired)
	c.drainControlQUICGeneration(generation)
	serving := c.serving.Load()
	if ccfg != nil && serving != nil && (*serving).Err() == nil {
		go func() {
			ctx, cancel := context.WithTimeout(*serving, c.cfg.DialTimeout)
			defer cancel()
			if fresh, err := c.acquireControlQUICGeneration(ctx, *ccfg); err == nil {
				fresh.releaseBorrow()
			}
		}()
	}
}

func (c *Client) retireControlQUICGeneration(generation *controlQUICGeneration, reason string) {
	if generation == nil {
		return
	}
	c.quicMu.Lock()
	if c.quicGeneration == generation {
		c.quicGeneration = nil
	}
	c.quicMu.Unlock()
	generation.close(reason)
}

// laneJoinResult carries an asynchronous lane join back to the decision loop.
type laneJoinResult struct {
	lane *mpLane
	id   uint64
	err  error
	// replacement distinguishes a join opened because the flow has no lane
	// left from one opened to widen a healthy bundle. Only the first is a
	// replacement attempt, and the result arrives too late to tell by looking
	// at the flow: by then it may have recovered or died.
	replacement bool
	// attempt is the flow's replacement ordinal for a replacement join, as
	// counted into lane_replacement_attempts, and zero otherwise.
	attempt uint64
	// stall identifies the live TCP lane named in a replacement JOIN.
	stall *laneReplacementHint
}

// errLaneJoinRejected reports that the peer answered a lane join and refused
// it, as opposed to the join failing to complete. The distinction decides two
// things: a refusal is not evidence that UDP is unhealthy -- the handshake
// completed and the peer replied, so marking the transport down here would
// eventually push unrelated flows onto the TCP fallback -- and it is a policy
// answer that will not change during this flow, so the search should stop
// rather than back off and retry. A peer pinned to a lower lane ceiling than
// this endpoint is the ordinary way to reach it.
var errLaneJoinRejected = errors.New("lane join rejected")

// errLaneJoinCapacity is a refusal by the peer's own lane admission ceiling,
// in contrast to errLaneJoinRejected's permanent answers about the session.
// It says nothing about the session and nothing about the path: the flow the
// lane would join is alive, and the answer can change as lanes come and go,
// so it neither ends a rescue round early nor marks the session unresumable.
// The ordinary way to reach it is several rescue JOINs racing the peer's
// lane cap, where all but the first admitted are supposed to lose.
var errLaneJoinCapacity = errors.New("lane join refused by peer lane capacity")

// errLaneJoinTCPMode is the peer saying the flow has already committed to
// TCP fallback, so a QUIC lane can never be admitted to it. It stays an
// errLaneJoinRejected -- a configuration-pinned QUIC client has no TCP commit
// to make and must fail the flow fast as before -- but an AUTO recovery path
// matches it specifically to commit to TCP at once instead of spending its
// replacement grace on QUIC retries the peer has already ruled out.
var errLaneJoinTCPMode = fmt.Errorf("%w: flow switched to TCP fallback", errLaneJoinRejected)

// errBulkConnectionLimit is a scheduling answer, not a transport failure.
// The caller keeps the flow on its pooled control connection when every
// isolation slot is occupied. Falling back to a dedicated connection here
// would silently bypass the descriptor and handshake budget this limit exists
// to enforce.
var errBulkConnectionLimit = errors.New("bulk lane connection limit reached")

func dedicatedBulkFallbackAllowed(err error) bool {
	return err != nil &&
		!errors.Is(err, errBulkConnectionLimit) &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded)
}

func (c *Client) openJoinLane(ctx context.Context, kind TransportKind, sessionID [16]byte, flowID, laneID uint64) (*mpLane, error) {
	if c.openJoinLaneForTest != nil {
		return c.openJoinLaneForTest(ctx, kind, laneID)
	}
	if kind != TransportQUIC && kind != TransportTCP {
		return nil, fmt.Errorf("unsupported join transport %q", kind)
	}
	c.carrierShadow.noteJoinAttempt(ctx, sessionID, flowID, laneID, kind)
	if kind == TransportQUIC && c.cfg.EnableQUICPool {
		if lane, poolErr := c.openPooledJoinLane(ctx, sessionID, flowID, laneID); poolErr == nil {
			return lane, nil
		} else if !dedicatedBulkFallbackAllowed(poolErr) || c.singleTopology() {
			// Under topology=single the only secondary connections are the
			// fan-out's, and a dedicated dial would escape its budget; the
			// flow stays on the preferred connection.
			return nil, poolErr
		} else {
			c.cfg.Logger.Debug("pooled lane join unavailable; using dedicated lane", "error", poolErr)
		}
	}
	lane, err := c.dialJoinLane(ctx, kind, sessionID, laneID)
	if err != nil {
		return nil, err
	}
	return c.completeLaneJoin(ctx, lane, flowID, 0)
}

// openControlPoolJoinLane restores the control role on the one replacement
// generation shared by every affected flow. It is intentionally separate from
// openPooledJoinLane: that pool gives a bulk flow an exclusive congestion
// controller, while this pool is the multiplexed control failure domain being
// rebuilt.
func (c *Client) openControlPoolJoinLane(ctx context.Context, sessionID [16]byte, flowID, laneID uint64) (*mpLane, error) {
	c.carrierShadow.noteJoinAttempt(ctx, sessionID, flowID, laneID, TransportQUIC)
	lane, err := c.dialLaneMode(ctx, TransportQUIC, sessionID, laneID, true)
	if err != nil {
		return nil, err
	}
	return c.completeLaneJoin(ctx, lane, flowID, protocol.FlagReserveControl)
}

// laneJoinIOError reports a JOIN write or read that failed after the join's
// context ended as that context's error, with the I/O error as its cause.
// bindHandshake interrupts a blocked handshake on cancellation by moving the
// socket deadline to now, so the I/O error alone is an i/o timeout and would
// be counted and logged as a `timeout` for a flow that had already ended. A
// handshake that runs out its own budget on a live context stays a timeout.
func laneJoinIOError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("%w: %w", ctxErr, err)
	}
	return err
}

func (c *Client) completeLaneJoin(ctx context.Context, lane *authenticatedLane, flowID uint64, flags uint16) (*mpLane, error) {
	_, finishHandshake := bindHandshake(ctx, lane.outer, handshakeBound(lane.outer, c.cfg.HandshakeTimeout))
	defer finishHandshake()
	payload := encodeLaneID(lane.laneID)
	// A version-1 gateway predates the explicit replacement, so on that wire
	// the same rescue is a plain JOIN: the gateway admits it by its own lane
	// rules (TCP handoff, or retiring a lane the transport has declared dead)
	// exactly as a v0.12 client's rescue was admitted.
	if hint, ok := ctx.Value(laneReplacementContextKey{}).(laneReplacementHint); ok && protocol.HasReplaceLane(lane.fc.wire) {
		flags |= protocol.FlagReplaceLane
		payload = encodeLaneReplacement(lane.laneID, hint.id)
	}
	if err := lane.fc.Write(protocol.Frame{Header: protocol.Header{
		Version: protocol.Version, Type: protocol.TypeJoin, Flags: flags,
		SessionID: lane.sessionID, FlowID: flowID, Class: protocol.ClassBulk,
	}, Payload: payload}); err != nil {
		// Classify before closing: a cancellation that lands while the
		// lane closes must not turn a live handshake timeout into one.
		err = laneJoinIOError(ctx, err)
		_ = lane.fc.Close()
		return nil, err
	}
	response, err := lane.fc.Read()
	if err != nil {
		// Classify before closing: a cancellation that lands while the
		// lane closes must not turn a live handshake timeout into one.
		err = laneJoinIOError(ctx, err)
		_ = lane.fc.Close()
		return nil, err
	}
	if response.Header.Type == protocol.TypeReset && response.Header.SessionID == lane.sessionID && response.Header.FlowID == flowID {
		_ = lane.fc.Close()
		if len(response.Payload) > 1 {
			switch session.ResetCode(response.Payload[0]) {
			case session.ResetFlowLimit:
				if string(response.Payload[1:]) == sessionPendingAnswer {
					return nil, errLaneJoinPending
				}
				return nil, fmt.Errorf("%w: %s", errLaneJoinCapacity, string(response.Payload[1:]))
			case session.ResetTransport:
				return nil, fmt.Errorf("%w: %s", errLaneJoinTCPMode, string(response.Payload[1:]))
			case session.ResetDestination:
				return nil, fmt.Errorf("%w: %s", errLaneJoinOpenFailed, string(response.Payload[1:]))
			}
			return nil, fmt.Errorf("%w: %s", errLaneJoinRejected, string(response.Payload[1:]))
		}
		return nil, errLaneJoinRejected
	}
	if response.Header.Type != protocol.TypeOpenOK || response.Header.SessionID != lane.sessionID || response.Header.FlowID != flowID || len(response.Payload) != 0 {
		_ = lane.fc.Close()
		return nil, errors.New("invalid lane join acknowledgement")
	}
	if err := finishHandshake(); err != nil {
		_ = lane.fc.Close()
		return nil, err
	}
	return &mpLane{
		id: lane.laneID, kind: lane.kind, fc: lane.fc,
		tcpStriping: lane.tcpStriping,
		control:     flags&protocol.FlagReserveControl != 0,
	}, nil
}

// openPooledJoinLane uses a bounded, separately authenticated QUIC connection
// for bulk streams. Mutual TLS authenticates the connection; the JOIN frame
// only identifies the existing flow and lane and cannot change its principal.
func (c *Client) openPooledJoinLane(ctx context.Context, sessionID [16]byte, flowID, laneID uint64) (*mpLane, error) {
	started := time.Now()
	outer, err := c.openBulkPoolStream(ctx)
	if err != nil {
		return nil, err
	}
	fc := newFrameConnLimited(outer, c.memoryLimits.frameReadBuffer, c.memoryLimits.eventQueue)
	fc.setPacketsOnStream(c.cfg.UDPOnStream)
	if err := checkPinnedWire(ctx, fc); err != nil {
		// The caller falls back to a dedicated lane offering only the
		// flow's version.
		_ = fc.Close()
		return nil, err
	}
	lane, err := c.completeLaneJoin(ctx, &authenticatedLane{
		fc: fc, outer: outer, sessionID: sessionID, kind: TransportQUIC, laneID: laneID,
	}, flowID, 0)
	if err != nil {
		return nil, err
	}
	c.cfg.Logger.Debug("bulk lane joined", "lane", laneID, "duration", time.Since(started))
	return lane, nil
}

// openBulkPoolStream reserves one secondary connection and opens its lane
// stream. Connections are created lazily, so one-shot and interactive-only
// clients pay no extra QUIC handshake, and each is reserved exclusively for
// the lane it carries so concurrent lanes keep independent 4-tuples and
// congestion state.
func (c *Client) openBulkPoolStream(ctx context.Context) (streamConn, error) {
	started := time.Now()
	dialCtx := ctx
	var cancel context.CancelFunc
	if c.cfg.DialTimeout > 0 {
		dialCtx, cancel = context.WithTimeout(ctx, c.cfg.DialTimeout)
		defer cancel()
	}
	entry, err := c.reserveBulkConn(dialCtx)
	if err != nil {
		return nil, err
	}
	if err := c.verifyBulkPath(dialCtx, entry); err != nil {
		c.releaseBulkConn(entry, true)
		return nil, err
	}
	stream, err := entry.conn.OpenStreamSync(dialCtx)
	if err != nil {
		c.releaseBulkConn(entry, entry.conn.Context().Err() != nil)
		return nil, err
	}
	c.cfg.Logger.Debug("bulk pool stream opened", "duration", time.Since(started), "connections", c.bulkConnCount())
	return &bulkPoolStreamConn{
		quicStreamConn: &quicStreamConn{stream: stream, conn: entry.conn, controller: entry.controller, closeConn: false, bulk: connBulkPath(entry.conn, c.memoryLimits.eventQueue)},
		owner:          c, entry: entry,
	}, nil
}

// reserveBulkConn returns an idle authenticated connection, or establishes a
// new one when every existing connection is already carrying a lane.
func (c *Client) reserveBulkConn(ctx context.Context) (*bulkConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.checkSystemResume()
	c.bulkMu.Lock()
	live := c.bulkConns[:0]
	for _, entry := range c.bulkConns {
		if entry.conn.Context().Err() != nil && !entry.busy {
			entry.stopIdleLocked()
			entry.close("queqiao stale bulk pool")
			continue
		}
		live = append(live, entry)
	}
	c.bulkConns = live
	for _, entry := range c.bulkConns {
		if !entry.busy && entry.conn.Context().Err() == nil && bulkConnFits(ctx, entry) {
			entry.busy = true
			entry.stopIdleLocked()
			c.bulkMu.Unlock()
			return entry, nil
		}
	}
	var retired *bulkConn
	if len(c.bulkConns)+len(c.bulkDials) >= c.maxBulkConns() {
		// An idle connection of another wire version is the one slot that
		// can be given back: closing it keeps the budget a budget, where
		// leaving it would send this flow to a dedicated dial outside it.
		evicted := -1
		for i, entry := range c.bulkConns {
			if !entry.busy && !bulkConnFits(ctx, entry) {
				evicted = i
				break
			}
		}
		if evicted < 0 {
			c.bulkMu.Unlock()
			return nil, errBulkConnectionLimit
		}
		retired = c.bulkConns[evicted]
		retired.stopIdleLocked()
		c.bulkConns = append(c.bulkConns[:evicted:evicted], c.bulkConns[evicted+1:]...)
	}
	epoch := c.bulkEpoch
	dialCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if c.bulkDials == nil {
		c.bulkDials = make(map[*byte]context.CancelFunc)
	}
	token := new(byte)
	c.bulkDials[token] = cancel
	c.bulkMu.Unlock()
	if retired != nil {
		retired.close("queqiao bulk pool wire version")
	}

	entry, err := c.dialBulkConn(dialCtx)
	// A successful handshake can span system sleep. Expire its old epoch
	// before publishing it, just as control-pool borrowers do after dialing.
	c.checkSystemResume()
	c.bulkMu.Lock()
	if epoch == c.bulkEpoch {
		delete(c.bulkDials, token)
	}
	if err != nil || epoch != c.bulkEpoch || dialCtx.Err() != nil {
		c.bulkMu.Unlock()
		if entry != nil {
			entry.close("queqiao obsolete bulk dial")
		}
		if err != nil {
			return nil, err
		}
		return nil, context.Canceled
	}
	entry.busy = true
	c.bulkConns = append(c.bulkConns, entry)
	c.bulkMu.Unlock()
	return entry, nil
}

// isolatedBulkConns bounds the secondary connections one client may hold.
//
// It is a count of concurrently isolated bulk flows, not of lanes. A flow's
// data lives on one lane, so a flow needs at most one of these -- but several
// bulk flows can be in flight at once, and each has to have its own or
// isolation is a queue rather than a policy. Capping this at one during the
// striping excision would have let exactly one bulk flow at a time leave the
// shared connection, which is the case the eight-flow live measurement is
// about.
//
// Eight is what the lane ceiling used to permit and is a bound on descriptors
// and handshakes rather than a tuning choice; a ninth concurrent bulk flow
// stays on the pooled connection, which is where it started.
const isolatedBulkConns = 8

// maxBulkConns is the bulk pool's connection budget: the profile's under
// isolation, and the explicit fan-out's (zero when off) under topology=single.
func (c *Client) maxBulkConns() int {
	if c.singleTopology() {
		return min(c.fanOutConnections(), c.memoryLimits.maxBulkConnections)
	}
	return c.memoryLimits.maxBulkConnections
}

func (c *Client) bulkConnCount() int {
	c.bulkMu.Lock()
	defer c.bulkMu.Unlock()
	return len(c.bulkConns)
}

func (c *Client) dialBulkConn(ctx context.Context) (*bulkConn, error) {
	started := time.Now()
	// A bulk connection is dialed for one flow's lane, so it offers that
	// flow's version; it is reused only by flows of the same version.
	conn, packet, err := dialQUICConnection(ctx, c.cfg.RemoteAddr, c.currentCredentials(), c.dialWires(ctx), c.cfg.DialTimeout, c.cfg.LocalAddress, c.cfg.SocketControl, c.observeTransientUDPSendFailure, c.windows(), c.hopDialConfig())
	if err != nil {
		return nil, err
	}
	entry := &bulkConn{conn: conn, packet: packet, verified: time.Now()}
	entry.controller = configureQUICController(conn, congestionConfig{
		hierarchicalPath: c.cfg.Profile.HierarchicalPath,
		kind:             c.cfg.Congestion, brutalBytesPerSecond: c.cfg.BrutalBytesPerSec,
		adaptiveMinBytesPerSec: c.cfg.AdaptiveMinBytesSec, adaptiveMaxBytesPerSec: c.cfg.AdaptiveMaxBytesSec,
		ccAPI: c.cfg.CCAPI, sched: c.cfg.Sched, scope: c.cfg.CongestionScope, principal: c.pathPrincipalNow, generation: c.uplinkGeneration.Load,
	})
	c.cfg.Logger.Debug("bulk QUIC pool authenticated", "duration", time.Since(started))
	return entry, nil
}

// controlPoolStreamConn keeps the count of flows sharing the pooled control
// connection accurate, which is what decides whether a bulk flow should move
// off it.
type controlPoolStreamConn struct {
	*quicStreamConn
	owner        *Client
	generation   *controlQUICGeneration
	proofStarted time.Time
	proofEpoch   uint64
	proofOnce    sync.Once
	once         sync.Once
}

func (s *controlPoolStreamConn) transportFailed(err error) {
	if s.generation == nil {
		return
	}
	// Check the connection before exempting stream teardown: an old EOF must
	// never hide a real failure of the generation which carried it.
	if s.generation.conn.Context().Err() != nil {
		s.generation.invalidatePathProof()
		s.owner.retireControlQUICGeneration(s.generation, "queqiao pooled connection failed")
		return
	}
	// FIN and our code-0 stream cancellation are stream lifecycle, not a
	// failed path. In particular, a late close from an old flow must not erase
	// a newer sibling's authenticated proof. Neither outcome renews it.
	if pooledStreamLifecycleEnd(err) {
		return
	}
	// Deadlines, nonzero cancellations, and unknown errors still require a
	// bounded probe on the next borrow without killing healthy siblings.
	s.generation.invalidatePathProof()
}

func pooledStreamLifecycleEnd(err error) bool {
	if pooledTransportTimedOut(err) {
		return false
	}
	// Follow single-cause wrappers only. A joined error can also carry a
	// timeout or unknown failure, so matching one lifecycle cause is unsafe.
	for err != nil {
		if err == io.EOF {
			return true
		}
		if streamErr, ok := err.(*quic.StreamError); ok {
			return streamErr.ErrorCode == 0
		}
		err = errors.Unwrap(err)
	}
	return false
}

func pooledTransportTimedOut(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var timeout interface{ Timeout() bool }
	return errors.As(err, &timeout) && timeout.Timeout()
}

func (s *controlPoolStreamConn) Close() error {
	s.finishOpen()
	err := s.quicStreamConn.Close()
	s.once.Do(func() {
		if s.generation != nil {
			s.generation.flows.Add(-1)
			s.generation.releaseBorrow()
		}
		if remaining := s.owner.quicPoolActive.Add(-1); remaining < 0 {
			s.owner.quicPoolActive.Store(0)
		}
	})
	return err
}

type bulkPoolStreamConn struct {
	*quicStreamConn
	owner *Client
	entry *bulkConn
	once  sync.Once
}

func (s *bulkPoolStreamConn) Close() error {
	err := s.quicStreamConn.Close()
	s.once.Do(func() { s.owner.releaseBulkConn(s.entry, s.entry.conn.Context().Err() != nil) })
	return err
}

// releaseBulkConn returns a connection to the idle set, or discards it when
// its transport is already dead. An idle connection is retained briefly so a
// following flow can skip the handshake, then closed.
func (c *Client) releaseBulkConn(entry *bulkConn, dead bool) {
	c.bulkMu.Lock()
	found := false
	for _, existing := range c.bulkConns {
		if existing == entry {
			found = true
			break
		}
	}
	entry.stopIdleLocked()
	entry.busy = false
	if !found {
		c.bulkMu.Unlock()
		entry.close("queqiao detached bulk pool release")
		return
	}
	if dead {
		remaining := c.bulkConns[:0]
		for _, existing := range c.bulkConns {
			if existing != entry {
				remaining = append(remaining, existing)
			}
		}
		c.bulkConns = remaining
		c.bulkMu.Unlock()
		entry.close("queqiao bulk pool failed")
		return
	}
	epoch := entry.idleEpoch
	entry.idleTimer = time.AfterFunc(bulkPoolIdleTimeout, func() { c.expireBulkConn(entry, epoch) })
	c.bulkMu.Unlock()
}

func (c *Client) expireBulkConn(entry *bulkConn, epoch uint64) {
	c.bulkMu.Lock()
	if entry.busy || entry.idleEpoch != epoch {
		c.bulkMu.Unlock()
		return
	}
	remaining := c.bulkConns[:0]
	found := false
	for _, existing := range c.bulkConns {
		if existing == entry {
			found = true
			entry.stopIdleLocked()
			continue
		}
		remaining = append(remaining, existing)
	}
	c.bulkConns = remaining
	c.bulkMu.Unlock()
	if found {
		entry.close("queqiao bulk pool idle")
	}
}

func bulkLaneBudget(reserveControl bool) (bulk, controlReserve int) {
	if reserveControl {
		return 1, 1
	}
	return 1, 0
}

func (c *Client) manageLanes(ctx context.Context, flow *multipathFlow, sessionID [16]byte, flowID uint64, initialKind TransportKind) {
	// Everything below dials for this one flow, so it all speaks the flow's
	// version.
	ctx = withPinnedWire(ctx, flow.wire)
	if initialKind == TransportTCP {
		c.manageTCPBundle(ctx, flow, sessionID, flowID)
		return
	}
	if initialKind != TransportQUIC {
		return
	}
	if c.carriers != nil {
		c.manageCarrierBoundLanes(ctx, flow, sessionID, flowID)
		return
	}
	c.manageQUICLanes(ctx, flow, sessionID, flowID)
}

func (c *Client) manageQUICLanes(ctx context.Context, flow *multipathFlow, sessionID [16]byte, flowID uint64) {
	_, controlReserve := bulkLaneBudget(flow.reserveControlLane)
	manageCtx, manageCancel := context.WithCancel(ctx)
	defer manageCancel()
	// This goroutine is the only thing that opens a replacement lane for this
	// flow. When it returns -- budget spent, context gone, or handed off to the
	// bundle manager below, which marks the flow again when it returns in turn
	// -- the flow's replacement grace is waiting for something nobody will
	// send, and it should stop rather than leave the application in silence.
	defer flow.noteReplacementAbandoned()
	go func() {
		select {
		case <-flow.doneChan():
			manageCancel()
		case <-manageCtx.Done():
		}
	}()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	// Ownership transfers only when the manager receives the lane. A buffered
	// result can outlive this manager and leak its transport on cancellation.
	joins := make(chan laneJoinResult)
	joinPending := false
	isolated := false
	var lastDecision time.Time
	var recoveryBackoff time.Duration
	var nextRecovery time.Time
	recoveryAttempts := 0
	var lastRecoveryAttempt time.Time
	var isolationBlockedUntil time.Time
	var isolationBackoff time.Duration
	isolationAttempts := 0
	var nextStallRescue time.Time
	for {
		select {
		case <-flow.doneChan():
			return
		case <-manageCtx.Done():
			return
		case <-flow.stallSignals():
			// The watchdog suspects the lane, not declares it dead: the flow
			// still has one, so this is a rescue beside the existing lane,
			// not a replacement for a lost one. A flow with no lane at all is
			// the outage path below, which owns that case.
			if flow.doneChanClosed() {
				return
			}
			if len(flow.healthyLanes()) == 0 {
				continue
			}
			if flow.openConfirmationRequired.Load() {
				// A JOIN on another stream can overtake the optimistic OPEN
				// and get an "unknown session" refusal for a flow still being
				// established. Keep the original reliable stream and bounded
				// OPEN deadline in charge until OPEN_OK arrives. Actual lane
				// loss still takes the replacement path below.
				continue
			}
			now := time.Now()
			if now.Before(nextStallRescue) {
				continue
			}
			if err := c.runRescueRound(withShadowRescueTrigger(manageCtx, shadowRescueStall), flow, sessionID, flowID); err != nil {
				if manageCtx.Err() != nil || flow.doneChanClosed() {
					return
				}
				if errors.Is(err, errLaneJoinRejected) {
					// The suspect lane still counts as healthy locally, so no
					// replacement waiter will observe this flag. Close the flow
					// to release the application on this terminal peer answer.
					flow.noteRefusalCause(err)
					flow.resumeRefused.Store(true)
					c.cfg.Logger.Debug("peer cannot resume this association", "flow_id", flowID, "error", err)
					flow.closeAll()
					return
				}
				if errors.Is(err, errLaneJoinCapacity) && flow.laneCapacityRefusals() >= maxLaneRecoveryAttempts {
					// The ceiling answer is transient only while lanes
					// genuinely come and go. This many consecutive refusals
					// without one successful round is a wedged admission slot
					// the peer cannot see, so the flow fails fast here exactly
					// as it does for a permanent refusal, and the application
					// reconnects on a fresh flow.
					flow.resumeRefused.Store(true)
					c.cfg.Logger.Debug("peer lane capacity answer persisted; giving up on this association", "flow_id", flowID, "refusals", flow.laneCapacityRefusals())
					flow.closeAll()
					return
				}
				if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					c.cfg.Logger.Warn("stall rescue unavailable", "flow_id", flowID, "error", err)
				}
			}
			// The watchdog already paces pending-work rescue by measured RTT.
			// Do not stack exponential sleeps on top of handshake timeouts.
			nextStallRescue = time.Now().Add(flow.stallThreshold())
		case <-ticker.C:
			// The remote completion watcher can close its lanes just before
			// this scheduler tick. Both FIN directions are already known at
			// that point, so joining a tombstoned/unknown session would only
			// create noisy warnings and transient UDP-health penalties.
			if flow.finSent.Load() && flow.remoteFinSeen.Load() {
				flow.closeAll()
				return
			}
			for draining := true; draining; {
				select {
				case result := <-joins:
					joinPending = false
					switch {
					case result.err != nil:
						if manageCtx.Err() != nil || flow.doneChanClosed() {
							return
						}
						if errors.Is(result.err, errLaneJoinRejected) || errors.Is(result.err, errLaneJoinCapacity) {
							// The peer's ceiling, not a broken path. Keep the
							// flow where it is.
							isolated = true
							c.cfg.Logger.Debug("peer refused lane join; flow stays on the shared connection", "lane", result.id, "error", result.err)
							break
						}
						if errors.Is(result.err, errBulkConnectionLimit) {
							c.cfg.Logger.Debug("bulk isolation capacity occupied; flow stays on the shared connection", "lane", result.id)
						} else {
							c.cfg.Logger.Warn("bulk isolation lane unavailable", "lane", result.id, "error", result.err)
						}
						if isolationBackoff == 0 {
							isolationBackoff = minLaneProbeBackoff
						} else if isolationBackoff < maxLaneProbeBackoff {
							isolationBackoff *= 2
							if isolationBackoff > maxLaneProbeBackoff {
								isolationBackoff = maxLaneProbeBackoff
							}
						}
						isolationBlockedUntil = time.Now().Add(isolationBackoff)
					default:
						if err := flow.addLane(result.lane); err != nil {
							_ = result.lane.fc.Close()
							break
						}
						flow.confirmOpenByJoin()
						isolated = true
						if controlReserve > 0 && flow.laneCount() == controlReserve+1 {
							// The flow's first bulk lane is what moves it off
							// the shared control connection, which is what
							// keeps interactive traffic out of a bulk
							// congestion window. Count it so an operator can
							// see the policy act.
							c.metrics.BulkIsolated()
						}
					}
				default:
					draining = false
				}
			}
			snapshot := flow.snapshot()
			now := time.Now()
			if snapshot.HealthyLanes == 0 {
				if flow.doneChanClosed() {
					return
				}
				if recoveryAttempts >= maxLaneRecoveryAttempts {
					// Say so once, at the level a failing flow is reported at:
					// from here the flow fails immediately rather than waiting
					// out a grace nothing will arrive during.
					c.cfg.Logger.Info("lane recovery abandoned", "attempts", recoveryAttempts, "flow_id", flowID)
					return
				}
				if !nextRecovery.IsZero() && now.Before(nextRecovery) {
					continue
				}
				recoveryAttempts++
				lastRecoveryAttempt = now
				attempt := flow.noteReplacementAttempt()
				if err := c.runRescueRound(withShadowRescueTrigger(manageCtx, shadowRescueOutage), flow, sessionID, flowID); err != nil {
					err = classifyUnconfirmedRefusal(flow, err)
					flow.noteReplacementFailure(err)
					// The flow this belongs to is the whole point of the
					// line: a gateway record saying a flow failed with no
					// replacement cannot be told from one where none was
					// tried unless the attempts can be found by flow.
					// `attempt` is the flow's replacement ordinal, so the
					// last line logged for a flow matches the
					// lane_replacement_attempts on its completion record.
					// It is written for every counted failure, before the
					// refusal below can end the manager.
					c.logLaneRecoveryFailure(manageCtx, flowID, attempt, err)
					if errors.Is(err, errLaneJoinRejected) {
						// The peer answered, and its answer was that it does
						// not hold this session. That does not change: a
						// session identifier is random and is never reissued.
						// Retrying it spends the flow's whole replacement
						// grace learning the same thing, so record the refusal
						// and let the flow fail now.
						flow.noteRefusalCause(err)
						flow.resumeRefused.Store(true)
						c.cfg.Logger.Debug("peer cannot resume this association", "flow_id", flowID, "error", err)
						return
					}
					if recoveryBackoff == 0 {
						recoveryBackoff = time.Second
					} else if recoveryBackoff < 15*time.Second {
						recoveryBackoff *= 2
						if recoveryBackoff > 15*time.Second {
							recoveryBackoff = 15 * time.Second
						}
					}
					nextRecovery = now.Add(recoveryBackoff)
				} else {
					// A replacement that succeeds its handshake can still fail
					// immediately. Keep a bounded exponential delay between all
					// attempts, not only failed handshakes.
					if recoveryBackoff == 0 {
						recoveryBackoff = time.Second
					}
					nextRecovery = now.Add(recoveryBackoff)
					if recoveryBackoff < 15*time.Second {
						recoveryBackoff *= 2
						if recoveryBackoff > 15*time.Second {
							recoveryBackoff = 15 * time.Second
						}
					}
				}
				continue
			}
			// A replacement that survives one 500-ms scheduler tick is not yet
			// stable. Reset the lifetime budget only after a sustained healthy
			// dwell; otherwise accept-then-close peers can bypass the cap by
			// keeping each replacement alive very briefly.
			if recoveryAttempts > 0 && !lastRecoveryAttempt.IsZero() && time.Since(lastRecoveryAttempt) >= laneRecoveryResetAfter {
				recoveryAttempts = 0
				recoveryBackoff = 0
				nextRecovery = time.Time{}
				lastRecoveryAttempt = time.Time{}
			}
			// Once a TCP rescue lane is installed, keep the session on it.
			if hasTCPLane(flow) {
				retired := flow.retireLanesExcept(TransportTCP)
				c.cfg.Logger.Info("flow handed off to TCP fallback", "retired_quic_lanes", retired, "tcp_lanes", flow.laneCount())
				c.manageTCPBundle(manageCtx, flow, sessionID, flowID)
				return
			}
			// Everything below is isolation, and it is over once it has
			// happened: a QUIC flow's data lives on one lane, so there is never
			// a second QUIC data lane to open.
			if isolated || controlReserve == 0 || joinPending {
				continue
			}
			// Reactive isolation, or under topology=single only an explicit
			// fan-out (§7).
			if !c.secondConnectionWanted(snapshot, func() *controlQUICGeneration { return flowGeneration(flow) }) {
				continue
			}
			// Do not consume the decision interval while the flow is still NEW
			// or INTERACTIVE. The classifier may cross its bulk byte/age
			// boundary just after such a tick.
			if !lastDecision.IsZero() && now.Sub(lastDecision) < laneDecisionInterval {
				continue
			}
			lastDecision = now
			if isolationAttempts >= maxLaneProbeAttempts || flow.doneChanClosed() ||
				now.Before(isolationBlockedUntil) {
				continue
			}
			laneID, err := flow.allocateJoinID()
			if err != nil {
				return
			}
			isolationAttempts++
			joinPending = true
			// Open the lane off the decision loop. On a saturated path the
			// join's own handshake queues behind the flow's data and has been
			// measured taking several seconds; doing it inline would leave the
			// flow blind to a lane failure meanwhile.
			go func() {
				lane, err := c.openJoinLane(manageCtx, TransportQUIC, sessionID, flowID, laneID)
				select {
				case joins <- laneJoinResult{lane: lane, id: laneID, err: err}:
				case <-manageCtx.Done():
					if lane != nil {
						_ = lane.fc.Close()
					}
				}
			}()
		}
	}
}

// manageTCPBundle maintains a bounded group of independent reliable paths for
// a TCP-only flow. Extra lanes are opened only after bulk classification (or
// its asymmetric-download prewarm), but one lane is always recoverable. The
// expansion failure budget is deliberately separate from zero-lane recovery:
// an endpoint refusing lane 16 must not prevent a later replacement of the
// one connection the flow still needs to remain alive.
func (c *Client) manageTCPBundle(ctx context.Context, flow *multipathFlow, sessionID [16]byte, flowID uint64) {
	manageCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// As in manageQUICLanes: once this returns, nothing will open another lane
	// for the flow, and its replacement grace has nothing left to wait for.
	defer flow.noteReplacementAbandoned()
	go func() {
		select {
		case <-flow.doneChan():
			cancel()
		case <-manageCtx.Done():
		}
	}()

	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	// Keep ownership with the dialer until this manager accepts the result.
	// On shutdown an undelivered lane is closed by the dialer instead.
	joins := make(chan laneJoinResult)
	pending := 0
	bundleFailures := 0
	recoveryAttempts := 0
	// stallRescues is the stall watchdog's budget, kept apart from the
	// zero-lane one above. A rescue beside a lane that is still open is a
	// different event from losing that lane: when they shared one counter, a
	// flow rescued this many times in the reset window lost its last lane
	// with nothing left to spend, and waited out its whole replacement grace
	// without a single counted attempt (issue #53).
	stallRescues := 0
	var lastRecoveryAttempt time.Time
	bundleDisabled := false
	// bundleCapacityBlockedUntil pauses widening after the peer answers a
	// bundle join with its lane ceiling. The ceiling answer is transient by
	// design -- lanes come and go -- so the pause expires with the recovery
	// cooldown and a successful join clears it, rather than one refusal
	// disabling widening for the flow's life.
	var bundleCapacityBlockedUntil time.Time
	activated := false
	var nextAttempt time.Time
	var retryBackoff time.Duration
	var lastFailure time.Time
	observedLaneFailures := flow.laneFailureCount()

	launch := func(replacement bool, stall *laneReplacementHint) bool {
		laneID, err := flow.allocateJoinID()
		if err != nil {
			return false
		}
		var attempt uint64
		if replacement {
			// The manager's select can take a tick that arrived with the
			// flow's end, and a replacement dialled then reached the gateway
			// after the completion record had been written without it.
			var ok bool
			if attempt, ok = flow.beginReplacementAttempt(); !ok {
				return false
			}
		}
		pending++
		go func() {
			joinCtx := manageCtx
			if stall != nil {
				joinCtx = context.WithValue(joinCtx, laneReplacementContextKey{}, *stall)
				// A stall-driven bundle join is this manager's rescue round.
				joinCtx = flow.carrierShadow.noteRescue(withShadowRescueTrigger(joinCtx, shadowRescueStall), flow)
			}
			lane, joinErr := c.openJoinLane(joinCtx, TransportTCP, sessionID, flowID, laneID)
			select {
			case joins <- laneJoinResult{lane: lane, id: laneID, err: joinErr, replacement: replacement, attempt: attempt, stall: stall}:
			case <-manageCtx.Done():
				if lane != nil {
					_ = lane.fc.Close()
				}
			}
		}()
		return true
	}

	for {
		select {
		case <-flow.doneChan():
			return
		case <-manageCtx.Done():
			return
		case <-flow.stallSignals():
			// Keep the old stream available until the peer acknowledges its
			// replacement. A stale signal can arrive after an ACK cleared the hint.
			hint := flow.rescueHint.Load()
			lanes := flow.healthyLanes()
			now := time.Now()
			if hint == nil || len(lanes) != 1 || lanes[0].kind != TransportTCP ||
				lanes[0].id != hint.id || !lanes[0].suspected.Load() || pending != 0 ||
				flow.openConfirmationRequired.Load() || flow.localAbortSent.Load() ||
				(flow.finSent.Load() && flow.remoteFinSeen.Load()) ||
				stallRescues >= maxLaneRecoveryAttempts || now.Before(nextAttempt) {
				break
			}
			if launch(false, hint) {
				stallRescues++
				lastRecoveryAttempt = now
				nextAttempt = now.Add(flow.stallThreshold())
			}
		case result := <-joins:
			if pending > 0 {
				pending--
			}
			result.err = classifyUnconfirmedRefusal(flow, result.err)
			if result.err != nil {
				if result.replacement {
					flow.noteReplacementFailure(result.err)
					// Every counted failure gets its line, written before
					// the refusal and shutdown paths below can return, so a
					// rejected zero-lane join is not left with only the
					// completion record's count.
					c.logTCPJoinFailure(manageCtx, flowID, result, -1)
				}
				if manageCtx.Err() != nil || flow.doneChanClosed() {
					return
				}
				if errors.Is(result.err, errLaneJoinRejected) {
					bundleDisabled = true
					if result.stall != nil || flow.laneCount() == 0 {
						flow.noteRefusalCause(result.err)
						flow.resumeRefused.Store(true)
						if result.stall != nil {
							flow.closeAll()
						}
						return
					}
					c.cfg.Logger.Debug("peer refused TCP bundle lane", "flow_id", flowID, "lane", result.id, "error", result.err)
					continue
				}
				if errors.Is(result.err, errLaneJoinCapacity) {
					// The peer's lane ceiling, not a lost session: stop
					// widening for the cooldown, but the lanes the bundle
					// has stay valid.
					bundleCapacityBlockedUntil = time.Now().Add(laneRecoveryResetAfter)
					c.cfg.Logger.Debug("peer lane capacity reached for TCP bundle", "flow_id", flowID, "lane", result.id, "error", result.err)
					continue
				}
				bundleFailures++
				lastFailure = time.Now()
				if retryBackoff == 0 {
					retryBackoff = time.Second
				} else if retryBackoff < 15*time.Second {
					retryBackoff *= 2
					if retryBackoff > 15*time.Second {
						retryBackoff = 15 * time.Second
					}
				}
				nextAttempt = time.Now().Add(retryBackoff)
				if bundleFailures >= maxLaneRecoveryAttempts {
					bundleDisabled = true
				}
				if !result.replacement {
					// A replacement's line was written above.
					c.logTCPJoinFailure(manageCtx, flowID, result, bundleFailures)
				}
				continue
			}
			if err := flow.addLane(result.lane); err != nil {
				_ = result.lane.fc.Close()
				continue
			}
			flow.confirmOpenByJoin()
			if result.stall != nil {
				flow.retireLaneByID(result.stall.id)
				flow.clearRescueReplacementSnapshot(result.stall)
				c.metrics.LaneReplacement()
			}
			if flow.remoteFinSeen.Load() && flow.laneCount() > 1 {
				// The peer has no more bytes to send. This join was launched before
				// its FIN arrived and is no longer useful; keep one reliable lane
				// for a possible upload half-close, but do not resurrect the bundle.
				flow.closeFailedLane(result.lane)
				continue
			}
			c.cfg.Logger.Debug("TCP bundle lane joined", "lane", result.id, "lanes", flow.laneCount())
			// A fresh lane just proved the ceiling has room again.
			bundleCapacityBlockedUntil = time.Time{}
		case <-ticker.C:
		}

		if flow.finSent.Load() && flow.remoteFinSeen.Load() {
			flow.closeAll()
			return
		}
		// A fully closed local application has sent CLOSE_ABORT and explicitly
		// declared that it will neither read nor write more bytes. Replacing the
		// lane after the server acts on that marker can only resurrect a flow
		// which is already complete.
		if flow.localAbortSent.Load() || (flow.localClosed.Load() && flow.remoteFinSeen.Load()) {
			return
		}
		flow.refreshClass()
		now := time.Now()
		failures := flow.laneFailureCount()
		if failures > observedLaneFailures {
			bundleFailures += int(failures - observedLaneFailures)
			observedLaneFailures = failures
			lastFailure = now
			if bundleFailures >= maxLaneRecoveryAttempts {
				bundleDisabled = true
			}
		}
		if bundleFailures > 0 && !lastFailure.IsZero() && now.Sub(lastFailure) >= laneRecoveryResetAfter {
			bundleFailures = 0
			bundleDisabled = false
			retryBackoff = 0
			nextAttempt = time.Time{}
			lastFailure = time.Time{}
		}

		snapshot := flow.snapshot()
		healthy := tcpLaneCount(flow)
		if healthy == 0 {
			if pending != 0 {
				continue
			}
			if recoveryAttempts >= maxLaneRecoveryAttempts {
				// As in manageQUICLanes: nothing below will open another
				// lane, so say so and return. The deferred abandonment
				// fails the flow now instead of leaving it to wait out a
				// grace nothing will arrive during.
				c.cfg.Logger.Info("lane recovery abandoned", "attempts", recoveryAttempts, "flow_id", flowID)
				return
			}
			if now.Before(nextAttempt) {
				continue
			}
			recoveryAttempts++
			lastRecoveryAttempt = now
			launch(true, nil)
			continue
		}
		// An accept-then-close peer must not reset the replacement budget on
		// every successful handshake. Only a lane that remains healthy for a
		// sustained dwell proves recovery, matching the QUIC rescue policy.
		if (recoveryAttempts > 0 || stallRescues > 0) && !lastRecoveryAttempt.IsZero() && now.Sub(lastRecoveryAttempt) >= laneRecoveryResetAfter {
			recoveryAttempts = 0
			stallRescues = 0
			lastRecoveryAttempt = time.Time{}
		}
		if flow.remoteFinSeen.Load() {
			continue
		}
		if c.cfg.TCPFallbackLanes <= 1 || !flow.tcpStriping.Load() || bundleDisabled || now.Before(bundleCapacityBlockedUntil) {
			continue
		}
		if snapshot.Class != classifier.ClassBulk && !shouldPrewarmBulkLane(snapshot) {
			continue
		}
		if !activated {
			activated = true
			flow.tcpStriping.Store(true)
			c.cfg.Logger.Info("TCP fallback striping activated", "target_lanes", c.cfg.TCPFallbackLanes)
		}
		if now.Before(nextAttempt) {
			continue
		}
		missing := c.cfg.TCPFallbackLanes - healthy - pending
		for range missing {
			// Widening a bundle that already has a healthy lane is not a
			// replacement, and counting it as one would bury the flows that
			// have nothing left in the ordinary run of bulk transfers.
			if !launch(false, nil) {
				break
			}
		}
	}
}

func tcpLaneCount(flow *multipathFlow) int {
	count := 0
	for _, lane := range flow.healthyLanes() {
		if lane.kind == TransportTCP {
			count++
		}
	}
	return count
}

// hasTCPLane reports whether the flow has been rescued onto TLS/TCP. Once it
// has, the session stays there: mixing a reliable stream lane with a QUIC one
// compounds head-of-line blocking and makes the fallback less predictable.
func hasTCPLane(flow *multipathFlow) bool {
	for _, lane := range flow.healthyLanes() {
		if lane.kind == TransportTCP {
			return true
		}
	}
	return false
}

func shouldPrewarmBulkLane(snapshot flowSnapshot) bool {
	if snapshot.Elapsed < bulkLanePrewarmAge || snapshot.Bytes < bulkLanePrewarmBytes {
		return false
	}
	smaller, larger := snapshot.BytesUp, snapshot.BytesDown
	if smaller > larger {
		smaller, larger = larger, smaller
	}
	if smaller == 0 {
		return larger >= bulkLanePrewarmBytes
	}
	return larger/smaller >= bulkLaneAsymmetry
}

// rescueAttempt is one dial+JOIN strategy in a parallel rescue round.
type rescueAttempt func(ctx context.Context) (*mpLane, error)

// runRescueRound executes one parallel rescue round under the flow's
// in-flight guard: the stall watchdog stays silent for the round, and any
// request it managed to queue just before the guard engaged is dropped
// afterwards, because the round has just changed the state that request
// described.
func (c *Client) runRescueRound(ctx context.Context, flow *multipathFlow, sessionID [16]byte, flowID uint64) error {
	hint := flow.rescueHint.Load()
	if hint != nil {
		ctx = context.WithValue(ctx, laneReplacementContextKey{}, *hint)
	}
	flow.rescueInFlight.Store(true)
	ctx = flow.carrierShadow.noteRescue(ctx, flow)
	err := c.openParallelRescue(ctx, flow, sessionID, flowID)
	flow.rescueInFlight.Store(false)
	// The capacity streak is kept per round rather than per attempt: a round
	// is the unit the peer's ceiling answer is believed or doubted on, and
	// the attempts inside one round race exactly because only one of them is
	// supposed to win.
	if errors.Is(err, errLaneJoinCapacity) {
		flow.noteLaneCapacityRefusal()
	} else {
		flow.resetLaneCapacityRefusals()
	}
	if err == nil {
		if hint != nil {
			// The peer retired this lane before acknowledging the JOIN. Mirror
			// that transition locally instead of waiting for its old reader to
			// time out and overwrite the next round's replacement identity.
			flow.retireLaneByID(hint.id)
			flow.clearRescueReplacementSnapshot(hint)
		}
	}
	select {
	case <-flow.stallSignals():
	default:
	}
	return err
}

// logLaneRecoveryFailure writes the per-attempt record for a zero-lane QUIC
// recovery round that returned an error.
//
// A round that ran out of time is written at info rather than skipped. It is
// the case issue #53 needs to see -- a path that will not carry a handshake
// -- and it used to leave no per-attempt line at all, so the only trace was
// the last-failure category on the flow's completion record. It stays below
// warn because on a lossy path it is the expected way for a round to end, and
// the flow's own failure, if it comes, is already a warning. A round is
// bounded by maxLaneRecoveryAttempts per outage, so this cannot become a
// storm.
//
// Cancellation stays out of the default log: the manager's context ends with
// the flow, and a round stopped because both directions finished is a flow
// completing, not a recovery failing. It is kept at debug for the rare
// cancellation that is neither.
//
// A peer refusal (session unknown, or its lane ceiling) is also written at
// info: the handshake was carried and answered, which is the distinction the
// measurement needs, and the gateway reports its side of it as `lane join
// refused` at the same level.
func (c *Client) logLaneRecoveryFailure(manageCtx context.Context, flowID, attempt uint64, err error) {
	level, ok := laneRecoveryFailureLevel(manageCtx, err)
	if !ok {
		return
	}
	c.cfg.Logger.Log(context.Background(), level, "lane recovery unavailable", "flow_id", flowID,
		"attempt", attempt, "failure_kind", replacementFailureKind(err), "error", err)
}

// laneRecoveryFailureLevel is the level a failed recovery join is logged at on
// either transport, and false when it should not be logged at all.
//
// It is decided from the same category the line reports as failure_kind, so
// the two cannot disagree: a TCP JOIN that runs into the socket deadline set
// for its handshake is os.ErrDeadlineExceeded rather than a context deadline,
// and is still a `timeout` logged at the timeout level.
func laneRecoveryFailureLevel(manageCtx context.Context, err error) (slog.Level, bool) {
	switch replacementFailureKind(err) {
	case "canceled":
		if manageCtx.Err() != nil {
			return 0, false
		}
		return slog.LevelDebug, true
	case "timeout", "peer_rejected", "peer_capacity", "open_unconfirmed", "open_failed", "open_pending":
		return slog.LevelInfo, true
	}
	return slog.LevelWarn, true
}

// logTCPJoinFailure writes "TCP bundle lane unavailable", keyed the same way
// as the QUIC "lane recovery unavailable" line so the attempts behind one
// failed flow can be found by flow_id whichever transport carried them.
//
// A replacement of a lost last lane carries `attempt`, the same ordinal the
// QUIC line uses, and is written for every counted failure at the levels
// laneRecoveryFailureLevel gives. A join widening a healthy bundle is not a
// replacement: it has no `attempt`, carries the bundle's own back-off count
// as `failures`, and is written only for the failures that count against
// that back-off, at warn as before.
func (c *Client) logTCPJoinFailure(manageCtx context.Context, flowID uint64, result laneJoinResult, bundleFailures int) {
	level := slog.LevelWarn
	fields := []any{"flow_id", flowID, "lane", result.id, "replacement", result.replacement}
	if result.replacement {
		var ok bool
		if level, ok = laneRecoveryFailureLevel(manageCtx, result.err); !ok {
			return
		}
		fields = append(fields, "attempt", result.attempt)
	}
	fields = append(fields, "failure_kind", replacementFailureKind(result.err), "error", result.err)
	if !result.replacement {
		fields = append(fields, "failures", bundleFailures)
	}
	c.cfg.Logger.Log(context.Background(), level, "TCP bundle lane unavailable", fields...)
}

type laneReplacementHint struct{ id uint64 }

type laneReplacementContextKey struct{}

// openParallelRescue installs a QUIC race winner, or a sequential TCP
// handoff after that race fails. A TCP JOIN mutates the server before its
// response arrives, so it must never compete with a possible QUIC winner.
func (c *Client) openParallelRescue(ctx context.Context, flow *multipathFlow, sessionID [16]byte, flowID uint64) error {
	lane, err := c.openRescueLane(ctx, flow, sessionID, flowID)
	if err != nil {
		return err
	}
	if err := c.installRecoveryLane(flow, lane); err != nil {
		return err
	}
	c.cfg.Logger.Info("lane rescue joined", "flow", flowID, "lane", lane.id, "transport", lane.kind)
	return nil
}

func (c *Client) openRescueLane(ctx context.Context, flow *multipathFlow, sessionID [16]byte, flowID uint64) (*mpLane, error) {
	if flow.finSent.Load() && flow.remoteFinSeen.Load() {
		return nil, context.Canceled
	}
	attempts := []rescueAttempt{func(ctx context.Context) (*mpLane, error) {
		return c.openQUICRecoveryLane(ctx, flow, sessionID, flowID)
	}}
	for len(attempts) < metrics.RescueAttemptSlots {
		attempts = append(attempts, func(ctx context.Context) (*mpLane, error) {
			return c.openSprayedQUICRescueJoin(ctx, flow, sessionID, flowID)
		})
	}
	if c.cfg.Transport == TransportAuto && (!flow.reserveControlLane || !c.cfg.EnableQUICPool) {
		// Preserve the unpooled AUTO policy: recover directly on TCP. There
		// is no shared generation to rebuild, and no QUIC racers may run
		// beside this irreversible handoff.
		attempts = nil
	}
	return c.raceRescueWithFallback(ctx, flow, attempts, func(ctx context.Context) (*mpLane, error) {
		laneID, err := flow.allocateJoinID()
		if err != nil {
			return nil, err
		}
		return c.openJoinLane(ctx, TransportTCP, sessionID, flowID, laneID)
	})
}

// raceRescueWithFallback makes the irreversible TCP handoff only after there
// can no longer be a client-selected QUIC winner. Late cancelled QUIC JOINs
// cannot undo TCP mode on the server. Capacity refusals can immediately
// hand off to TCP once the QUIC race ends. Permanent session refusals never
// trigger another JOIN.
func (c *Client) raceRescueWithFallback(ctx context.Context, flow *multipathFlow, attempts []rescueAttempt, tcp rescueAttempt) (*mpLane, error) {
	recoveryCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-flow.doneChan():
			cancel()
		case <-recoveryCtx.Done():
		}
	}()
	quicCtx := recoveryCtx
	quicCancel := func() {}
	if c.cfg.Transport == TransportAuto {
		quicCtx, quicCancel = context.WithTimeout(recoveryCtx, c.fallbackGrace())
	}
	lane, _, err := c.raceRescueAttempts(quicCtx, flow, attempts)
	quicCancel()
	if err == nil {
		return lane, nil
	}
	if recoveryCtx.Err() != nil {
		return nil, recoveryCtx.Err()
	}
	if c.cfg.Transport != TransportAuto {
		return nil, err
	}
	if errors.Is(err, errLaneJoinRejected) && !errors.Is(err, errLaneJoinTCPMode) {
		return nil, err
	}
	c.metrics.LaneRescueAttempt()
	lane, err = tcp(recoveryCtx)
	if err == nil {
		c.metrics.LaneRescueWin(0)
	}
	return lane, err
}

// openSprayedQUICRescueJoin is one independent QUIC dial+JOIN for the
// parallel rescue: its own connection, its own handshake retransmission
// schedule, and -- through the shared hop walk -- the next port in a shuffled
// permutation of the hop pool, which makes concurrent attempts uniform over
// the available ports without repeating one.
func (c *Client) openSprayedQUICRescueJoin(ctx context.Context, flow *multipathFlow, sessionID [16]byte, flowID uint64) (*mpLane, error) {
	laneID, err := flow.allocateJoinID()
	if err != nil {
		return nil, err
	}
	c.carrierShadow.noteJoinAttempt(ctx, sessionID, flowID, laneID, TransportQUIC)
	lane, err := c.dialJoinLane(ctx, TransportQUIC, sessionID, laneID)
	if err != nil {
		return nil, err
	}
	return c.completeLaneJoin(ctx, lane, flowID, 0)
}

// raceRescueAttempts runs a rescue round: every attempt starts together, the
// first successful JOIN wins, and the losers' contexts are cancelled at once.
// Losing lanes are closed wherever they surface -- an attempt finishing after
// the race was decided closes its own lane, and the drain collects any that
// completed in the window before the cancellation reached them.
//
// The race is deliberately not transactional with the server, which admits
// JOINs in arrival order while the winner here is the first finisher. What
// keeps a late losing JOIN from evicting the winner's server side at the
// lane ceiling is the server: a lane is unevictable while its JOIN handshake
// is in flight and for one path-detection budget afterwards, so the loser is
// refused by capacity instead (see retireOldestLane), and a capacity refusal
// is exactly the per-attempt failure errLaneJoinCapacity carries back here.
// Past that window no role or seniority shields a lane from a newer rescue.
func (c *Client) raceRescueAttempts(ctx context.Context, flow *multipathFlow, attempts []rescueAttempt) (*mpLane, int, error) {
	raceCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// A rescue handshake must not outlive its flow.
	go func() {
		select {
		case <-flow.doneChan():
			cancel()
		case <-raceCtx.Done():
		}
	}()
	type result struct {
		lane    *mpLane
		attempt int
		err     error
	}
	results := make(chan result, len(attempts))
	for i, attempt := range attempts {
		c.metrics.LaneRescueAttempt()
		go func(i int, attempt rescueAttempt) {
			lane, err := attempt(raceCtx)
			if err == nil && lane != nil && raceCtx.Err() != nil {
				// Finished after the race was decided: close it here rather
				// than trusting the drain to see it.
				_ = lane.fc.Close()
				lane = nil
				err = context.Canceled
			}
			results <- result{lane: lane, attempt: i, err: err}
		}(i, attempt)
	}
	drain := func(pending int) {
		for ; pending > 0; pending-- {
			if loser := <-results; loser.lane != nil {
				_ = loser.lane.fc.Close()
			}
		}
	}
	pending := len(attempts)
	var firstErr error
	for pending > 0 {
		var r result
		select {
		case r = <-results:
		case <-raceCtx.Done():
			go drain(pending)
			return nil, -1, raceCtx.Err()
		}
		pending--
		if r.err == nil && r.lane != nil {
			cancel()
			go drain(pending)
			c.metrics.LaneRescueWin(r.attempt)
			return r.lane, r.attempt, nil
		}
		if errors.Is(r.err, errLaneJoinRejected) {
			// Permanent session state is shared by all QUIC attempts. TCP
			// mode is handled by the sequential fallback phase above.
			cancel()
			go drain(pending)
			return nil, -1, r.err
		}
		if firstErr == nil {
			firstErr = r.err
		}
	}
	if firstErr == nil {
		firstErr = errors.New("lane rescue ran no attempts")
	}
	return nil, -1, firstErr
}

// openQUICRecoveryLane never commits TCP. Pooled flows first reuse the
// shared generation; the other racers supply independent QUIC connections.
func (c *Client) openQUICRecoveryLane(ctx context.Context, flow *multipathFlow, sessionID [16]byte, flowID uint64) (*mpLane, error) {
	if flow.reserveControlLane && c.cfg.EnableQUICPool {
		laneID, err := flow.allocateJoinID()
		if err != nil {
			return nil, err
		}
		return c.openControlPoolJoinLane(ctx, sessionID, flowID, laneID)
	}
	return c.openSprayedQUICRescueJoin(ctx, flow, sessionID, flowID)
}

func (c *Client) installRecoveryLane(flow *multipathFlow, lane *mpLane) error {
	if err := flow.addLane(lane); err != nil {
		_ = lane.fc.Close()
		return err
	}
	flow.confirmOpenByJoin()
	if lane.kind == TransportTCP {
		// The server committed the handoff at JOIN admission. Count it
		// locally only after its acknowledged lane is installed.
		c.metrics.Fallback()
		if c.cfg.TCPFallbackLanes > 1 {
			flow.tcpStriping.Store(lane.tcpStriping)
		}
	}
	c.metrics.LaneReplacement()
	return nil
}

func (c *Client) chooseAuthenticatedLane(ctx context.Context) (*authenticatedLane, error) {
	switch c.cfg.Transport {
	case TransportTCP:
		return c.dialAuthenticatedCandidate(ctx, TransportTCP)
	case TransportQUIC:
		return c.dialAuthenticatedCandidate(ctx, TransportQUIC)
	case TransportAuto:
		if !c.udpHealth.allow(time.Now()) {
			c.metrics.Fallback()
			return c.dialAuthenticatedCandidate(ctx, TransportTCP)
		}
		return c.raceUDPAndTCP(ctx)
	default:
		return nil, fmt.Errorf("unsupported transport %q", c.cfg.Transport)
	}
}

func (c *Client) dialAuthenticatedCandidate(ctx context.Context, kind TransportKind) (*authenticatedLane, error) {
	if c.dialAuthenticatedLaneForTest != nil {
		return c.dialAuthenticatedLaneForTest(ctx, kind)
	}
	return c.dialAuthenticatedLane(ctx, kind)
}

type laneResult struct {
	lane *authenticatedLane
	err  error
}

func (c *Client) raceUDPAndTCP(ctx context.Context) (*authenticatedLane, error) {
	raceCtx, cancel := context.WithCancel(ctx)
	keepQUICAttempt := false
	defer func() {
		if !keepQUICAttempt {
			cancel()
		}
	}()
	quicResult := make(chan laneResult, 1)
	go func() {
		lane, err := c.dialAuthenticatedCandidate(raceCtx, TransportQUIC)
		quicResult <- laneResult{lane: lane, err: err}
	}()
	timer := time.NewTimer(c.cfg.FallbackDelay)
	defer timer.Stop()
	select {
	case result := <-quicResult:
		if result.err == nil {
			c.udpHealth.observe(quicPathAvailable, time.Now())
			return result.lane, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		tcpLane, tcpErr := c.dialAuthenticatedCandidate(ctx, TransportTCP)
		tcpEvidence := quicPathNeutral
		if tcpErr == nil {
			tcpEvidence = quicPathAvailable
		}
		c.observeUDPPath(differentialQUICPathEvidence(classifyQUICPathEvidence(result.err), tcpEvidence), result.err)
		c.metrics.Fallback()
		if tcpErr != nil {
			c.reportEndpointTransportRaceFailure(result.err, tcpErr)
		}
		return tcpLane, tcpErr
	case <-timer.C:
	case <-ctx.Done():
		closeLateLane(quicResult)
		return nil, ctx.Err()
	}

	tcpResult := make(chan laneResult, 1)
	go func() {
		lane, err := c.dialAuthenticatedCandidate(raceCtx, TransportTCP)
		tcpResult <- laneResult{lane: lane, err: err}
	}()
	var quicErr, tcpErr error
	var tcpReady *authenticatedLane
	var standbyTimer *time.Timer
	var standbyC <-chan time.Time
	defer func() {
		if standbyTimer != nil {
			standbyTimer.Stop()
		}
	}()
	quicEvidence := quicPathNeutral
	for quicResult != nil || tcpResult != nil {
		select {
		case result := <-quicResult:
			quicResult = nil
			if result.err == nil {
				c.udpHealth.observe(quicPathAvailable, time.Now())
				cancel()
				closeAuthenticatedLane(tcpReady)
				closeLateLane(tcpResult)
				return result.lane, nil
			}
			quicErr = result.err
			quicEvidence = classifyQUICPathEvidence(result.err)
			if tcpReady != nil {
				c.observeUDPPath(differentialQUICPathEvidence(quicEvidence, quicPathAvailable), quicErr)
				c.metrics.Fallback()
				cancel()
				return tcpReady, nil
			}
		case result := <-tcpResult:
			tcpResult = nil
			if result.err == nil {
				if quicResult != nil {
					tcpReady = result.lane
					standbyTimer = time.NewTimer(c.fallbackGrace())
					standbyC = standbyTimer.C
					continue
				}
				c.observeUDPPath(differentialQUICPathEvidence(quicEvidence, quicPathAvailable), quicErr)
				c.metrics.Fallback()
				cancel()
				return result.lane, nil
			}
			tcpErr = result.err
		case <-standbyC:
			standbyC = nil
			c.metrics.Fallback()
			c.cfg.Logger.Info("QUIC preference window elapsed; using TCP without penalizing UDP health",
				"endpoint", c.cfg.RemoteAddr, "grace", c.fallbackGrace())
			if c.cfg.EnableQUICPool {
				// The current request has its bounded answer, while the one
				// coalesced pool dial keeps running. Its eventual success
				// restores QUIC for later flows; an explicit failure is the
				// conservative evidence the cooldown requires.
				keepQUICAttempt = true
				c.finishLatePooledQUIC(quicResult, cancel)
			} else {
				cancel()
				closeLateLane(quicResult)
			}
			return tcpReady, nil
		case <-ctx.Done():
			closeAuthenticatedLane(tcpReady)
			closeLateLane(quicResult)
			closeLateLane(tcpResult)
			return nil, ctx.Err()
		}
	}
	c.reportEndpointTransportRaceFailure(quicErr, tcpErr)
	return nil, fmt.Errorf("QUIC failed (%v); TCP fallback failed (%v)", quicErr, tcpErr)
}

func (c *Client) finishLatePooledQUIC(ch <-chan laneResult, cancel context.CancelFunc) {
	go func() {
		defer cancel()
		result := <-ch
		if result.err == nil {
			c.udpHealth.observe(quicPathAvailable, time.Now())
		} else {
			c.observeUDPPath(
				differentialQUICPathEvidence(classifyQUICPathEvidence(result.err), quicPathAvailable),
				result.err,
			)
		}
		closeAuthenticatedLane(result.lane)
	}()
}

func closeLateLane(ch <-chan laneResult) {
	if ch == nil {
		return
	}
	go func() {
		result := <-ch
		closeAuthenticatedLane(result.lane)
	}()
}

func closeAuthenticatedLane(lane *authenticatedLane) {
	if lane != nil && lane.fc != nil {
		_ = lane.fc.Close()
	}
}

// classifierConfig is the flow-classification policy this client's profile
// asks for. It is read per flow rather than cached so that a profile chosen at
// startup is visible in every flow the process creates, including ones opened
// long afterwards.
func (c *Client) classifierConfig() classifier.Config {
	cfg := c.cfg.Profile.Classifier
	if cfg.BulkBytes == 0 {
		cfg = profile.Default().Classifier
	}
	return phasedClassifierConfig(cfg, c.cfg.Classifier)
}

// declareClass asks the local capture agent what opened this connection, and
// applies whatever class the profile declares for it.
//
// It runs on the accept path, so everything about it is bounded and optional:
// no agent, an agent that has forgotten the flow, a process that exited, or a
// profile with no matching hint all leave the flow exactly as it would have
// been. What it buys is the first second, which is the window the classifier
// cannot cover and which a request shorter than it spends entirely inside.
func (c *Client) declareClass(ctx context.Context, inner net.Conn, flow *multipathFlow) {
	if !c.flowMeta.Enabled() || len(c.cfg.Profile.ClassHints) == 0 {
		return
	}
	port, ok := flowmeta.SourcePortOf(inner.RemoteAddr())
	if !ok {
		return
	}
	proc, err := c.flowMeta.BySourcePort(ctx, port)
	if err != nil {
		// A lookup failure is not a flow failure. It is logged at debug
		// because on a host with no agent it would otherwise be logged for
		// every connection.
		c.cfg.Logger.Debug("flow attribution unavailable", "error", err, "source_port", port)
		return
	}
	identity := proc.Identity()
	if identity == "" {
		return
	}
	class, ok := c.cfg.Profile.HintedClass(identity)
	if !ok {
		c.cfg.Logger.Debug("flow attributed with no matching hint", "identity", identity)
		return
	}
	flow.classifier.Declare(class)
	flow.publishClass(class)
	// Counted like any other transition. A declared class never passes through
	// Observe, so without this the whole mechanism is invisible in telemetry:
	// an operator reading class_transitions would see zero and conclude the
	// hints never fired, which is indistinguishable from them not being
	// configured.
	if c.metrics != nil {
		c.metrics.ClassTransition(int(class))
	}
	c.cfg.Logger.Debug("flow class declared from attribution",
		"identity", identity, "class", class)
}
