package graft

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"slices"
	"strconv"
	"time"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// portScanRoots returns the pids whose process trees own the ports
// WatchPorts reports, which are this daemon and every managed command. An adopted
// holder is not this daemon's descendant.
func (srv *Server) portScanRoots() []int {
	return append([]int{os.Getpid()}, srv.cmdRegistry.RunningPIDs()...)
}

// WatchPorts polls for listening ports owned by this daemon's process tree and
// its held commands' trees, and streams snapshots to the local daemon whenever
// the set changes.
func (srv *Server) WatchPorts(_ *graftv1.WatchPortsRequest, stream graftv1.GraftService_WatchPortsServer) error {
	if srv.role != ServerRoleRemote {
		return errors.New("port tracking not available (not a remote daemon)")
	}

	var lastPorts []ListeningPort

	// Send initial snapshot (may be empty).
	ports, err := GetPortsForParent(srv.portScanRoots()...)
	if err == nil {
		lastPorts = ports
	}

	if err := stream.Send(listeningPortsToProto(lastPorts)); err != nil {
		return errors.Wrap(err)
	}

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			ports, err := GetPortsForParent(srv.portScanRoots()...)
			if err != nil {
				continue
			}

			if listeningPortsEqual(lastPorts, ports) {
				continue
			}

			lastPorts = ports

			if err := stream.Send(listeningPortsToProto(ports)); err != nil {
				return errors.Wrap(err)
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}

func listeningPortsEqual(a, b []ListeningPort) bool {
	if len(a) != len(b) {
		return false
	}

	for i := range a {
		if a[i].Port != b[i].Port || a[i].Protocol != b[i].Protocol || a[i].Host != b[i].Host {
			return false
		}
	}

	return true
}

func listeningPortsToProto(ports []ListeningPort) *graftv1.WatchPortsResponse {
	resp := &graftv1.WatchPortsResponse{
		Ports: make([]*graftv1.PortInfo, 0, len(ports)),
	}

	for _, lp := range ports {
		resp.Ports = append(resp.Ports, &graftv1.PortInfo{
			Port:     uint32(lp.Port), //nolint:gosec // overflow okay
			Host:     lp.Host,
			Protocol: lp.Protocol,
		})
	}

	return resp
}

const (
	loopbackIPv4 = "127.0.0.1"
	loopbackIPv6 = "::1"
)

// dialableHost returns the address on which a program can be reached that listens on host. That is host, unless it means
// all addresses (including IPv6-mapped forms like ::ffff:0.0.0.0).
func dialableHost(host string) string {
	ip := net.ParseIP(host)

	switch {
	case host == "", ip != nil && ip.IsUnspecified() && ip.To4() != nil:
		return loopbackIPv4
	case ip != nil && ip.IsUnspecified():
		return loopbackIPv6
	default:
		return host
	}
}

var otherLoopback = map[string]string{loopbackIPv4: loopbackIPv6, loopbackIPv6: loopbackIPv4}

// listeningUDPHost returns the other loopback address if a program has the port only there, and else host. Dialing does not
// tell, since it works without a program.
func listeningUDPHost(host string, port int) string {
	other, ok := otherLoopback[host]
	if !ok {
		return host
	}

	found := host

	for _, listening := range getListeningPorts() {
		if listening.Protocol != ProtocolUDP || listening.Port != port {
			continue
		}

		switch dialable := dialableHost(listening.Host); {
		case dialable == host, listening.Host == "::": // the latter usually means IPv4 too
			return host
		case dialable == other:
			found = other
		}
	}

	return found
}

// ForwardPort handles a single forwarded TCP connection or UDP session.
// The first message must be ForwardPortStart identifying the target; subsequent messages
// relay raw bytes between the gRPC stream and a local network connection on the remote.
//

func (srv *Server) ForwardPort(stream graftv1.GraftService_ForwardPortServer) error {
	req, err := stream.Recv()
	if err != nil {
		return errors.Wrap(err)
	}

	startMsg := req.GetStart()
	if startMsg == nil {
		return errors.New("first ForwardPort message must be ForwardPortStart")
	}

	protocol := startMsg.GetProtocol()

	switch protocol {
	case "tcp", "udp":
	default:
		return errors.Errorf("unsupported protocol %q; must be \"tcp\" or \"udp\"", protocol)
	}

	host := dialableHost(startMsg.GetHost())
	if protocol == ProtocolUDP {
		host = listeningUDPHost(host, int(startMsg.GetPort()))
	}

	addr := net.JoinHostPort(host, strconv.Itoa(int(startMsg.GetPort())))

	slog.DebugContext(stream.Context(), "forwarding port",
		"protocol", protocol, "addr", addr)

	dialer := net.Dialer{
		Timeout: 10 * time.Second,
	}

	conn, err := dialer.DialContext(stream.Context(), protocol, addr)
	if other := otherLoopback[host]; err != nil && other != "" {
		// Nobody says on which one a program listens that graft did not start, or that has just restarted.
		otherAddr := net.JoinHostPort(other, strconv.Itoa(int(startMsg.GetPort())))
		if otherConn, otherErr := dialer.DialContext(stream.Context(), protocol, otherAddr); otherErr == nil {
			conn, err = otherConn, nil
		}
	}

	if err != nil {
		return errors.WrapPrefix(err, "error dialing forwarded port")
	}

	defer conn.Close()

	return relayBidi(stream, conn)
}

// relayBidi copies data bidirectionally between a gRPC ForwardPort stream and a net.Conn.
// It propagates TCP half-close so that protocols relying on FIN (e.g. HTTP request then
// close write, wait for response) work correctly.
//
// On error, the function returns immediately so that ForwardPort returns and gRPC tears
// down the stream, unblocking any goroutine stuck on stream.Recv. On clean half-close,
// it waits for the second direction to finish normally. errCh has buffer 2, so goroutines
// that exit after the function returns can always send without blocking.
//
//nolint:gocognit,cyclop // bidirectional relay inherently has branching in two goroutines
func relayBidi(stream graftv1.GraftService_ForwardPortServer, conn net.Conn) error {
	errCh := make(chan error, 2) //nolint:mnd // two directions
	_, isPacket := conn.(*net.UDPConn)

	// gRPC stream -> network connection
	go func() {
		for {
			req, err := stream.Recv()
			if err != nil {
				if errors.Is(err, io.EOF) {
					// Client closed send side; propagate half-close to the network conn.
					if tc, ok := conn.(*net.TCPConn); ok {
						tc.CloseWrite() //nolint:errcheck // best-effort half-close during shutdown
					}

					errCh <- nil

					return
				}

				errCh <- err

				return
			}

			// An empty UDP packet is one too.
			if payload := req.GetPayload(); len(payload) > 0 || isPacket {
				if _, err := conn.Write(payload); err != nil {
					errCh <- err

					return
				}
			}
		}
	}()

	// network connection -> gRPC stream
	go func() {
		buf := make([]byte, 32*1024)

		for {
			n, err := conn.Read(buf)
			if n > 0 || isPacket && err == nil {
				if sendErr := stream.Send(&graftv1.ForwardPortResponse{
					Payload: buf[:n],
				}); sendErr != nil {
					errCh <- sendErr

					return
				}
			}

			if err != nil {
				if errors.Is(err, io.EOF) {
					errCh <- nil
				} else {
					errCh <- err
				}

				return
			}
		}
	}()

	err1 := <-errCh
	if err1 != nil {
		// Error: close conn to unblock the Read goroutine promptly. This is not
		// redundant with the deferred conn.Close() in ForwardPort; it ensures the
		// goroutine makes progress immediately rather than waiting for gRPC teardown.
		// Returning causes ForwardPort to return, tearing down the stream and
		// unblocking any goroutine stuck on stream.Recv.
		conn.Close()

		return err1
	}

	// For non-TCP connections (e.g. UDP), CloseWrite is not available so the half-close
	// above was a no-op. Close the connection to unblock the Read goroutine, then drain
	// the second result and return. conn.Close() unblocks Read but NOT stream.Recv();
	// returning from the handler is what tears down the gRPC stream and unblocks Recv.
	if _, isTCP := conn.(*net.TCPConn); !isTCP {
		conn.Close()
		<-errCh

		return nil
	}

	// TCP clean half-close: wait for the second direction to finish normally.
	err2 := <-errCh

	return err2
}

// AddPortForwards adds explicit port forwards to a connection.
func (srv *Server) AddPortForwards(
	ctx context.Context,
	req *graftv1.AddPortForwardsRequest,
) (*graftv1.AddPortForwardsResponse, error) {
	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	conn, err := srv.connMgr.Connection(req.GetConnectionName())
	if err != nil {
		return nil, err
	}

	daemon := conn.lockedDaemon()

	// Add each forward and collect spec strings for config persistence. Those before one that fails stay.
	specStrs := make([]string, 0, len(req.GetPorts()))

	var addErr error

	for _, p := range req.GetPorts() {
		spec := PortForwardSpecFromProto(p)

		if addErr = daemon.AddExplicitPortForward(ctx, spec); addErr != nil {
			break
		}

		specStrs = append(specStrs, spec.String())
	}

	for idx, connConfig := range srv.rootConfig.Connections {
		if connConfig.Name == conn.Name() {
			for _, specStr := range specStrs {
				if !slices.Contains(connConfig.Ports, specStr) {
					connConfig.Ports = append(connConfig.Ports, specStr)
				}
			}

			srv.rootConfig.Connections[idx] = connConfig

			break
		}
	}

	saveErr := srv.saveConfig()

	if addErr != nil {
		return nil, addErr
	}

	return &graftv1.AddPortForwardsResponse{}, saveErr
}

// RemovePortForwards removes explicit port forwards from a connection. The local port of a forward does not matter. An error
// is returned if one of the ports is not forwarded at all, and then none is removed.
func (srv *Server) RemovePortForwards(
	_ context.Context,
	req *graftv1.RemovePortForwardsRequest,
) (*graftv1.RemovePortForwardsResponse, error) {
	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	conn, err := srv.connMgr.Connection(req.GetConnectionName())
	if err != nil {
		return nil, err
	}

	daemon := conn.lockedDaemon()

	conf := srv.configOf(conn)
	if conf == nil {
		return nil, errors.WrapSuffix(errConnectionNotFound, conn.Name())
	}

	isFor := func(key string) func(string) bool {
		return func(saved string) bool {
			spec, err := ParsePortSpec(saved)

			return err == nil && spec.key() == key
		}
	}

	autoDetected := make([]*graftv1.ExplicitPortForwardSpec, 0, len(req.GetPorts()))

	for _, p := range req.GetPorts() {
		spec := PortForwardSpecFromProto(p)

		if slices.ContainsFunc(conf.Ports, isFor(spec.key())) || daemon.IsExplicitPortForward(spec.Protocol, spec.RemotePort) {
			continue
		}

		if err := daemon.checkForwarded(spec); err != nil {
			return nil, err
		}

		autoDetected = append(autoDetected, p)
	}

	for _, p := range req.GetPorts() {
		spec := PortForwardSpecFromProto(p)
		daemon.RemoveExplicitPortForward(spec)
		conf.Ports = slices.DeleteFunc(conf.Ports, isFor(spec.key()))
	}

	return &graftv1.RemovePortForwardsResponse{
		AutoDetectedPorts: autoDetected,
	}, srv.saveConfig()
}

// checkForwarded returns an error if the remote port of spec is not forwarded, which names the one that is forwarded to a
// local port of that number, if any.
func (d *remoteDaemon) checkForwarded(spec PortForwardSpec) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if _, ok := d.portForwards[spec.key()]; ok {
		return nil
	}

	for _, fwd := range d.portForwards {
		if fwd.localPort == spec.RemotePort && fwd.protocol == spec.EffectiveProtocol() {
			return errors.Errorf("remote port %d is not forwarded. Local port %[1]d is that of remote port %d", spec.RemotePort, fwd.remotePort)
		}
	}

	return errors.Errorf("remote port %d is not forwarded", spec.RemotePort)
}
