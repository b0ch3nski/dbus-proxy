package main

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/godbus/dbus/v5"
)

const (
	proxyServiceName = "dbus.proxy" // Well-known name representing the proxy itself (this app)
	dbusBufferSize   = 1000         // Channel size for D-Bus message handling
)

// Services claimed on BUS B (Host) that forward calls to BUS A (Docker)
var servicesOnBusB = map[string]struct{}{
	"com.microsoft.identity.broker1": {},
}

// Services claimed on BUS A (Docker) that forward calls to BUS B (Host)
var servicesOnBusA = map[string]struct{}{
	"org.freedesktop.Notifications": {},
}

type pendingCall struct {
	created time.Time
	serial  uint32
	sender  string
}

type DBusProxy struct {
	busA           *dbus.Conn // Docker session bus
	busB           *dbus.Conn // Host session bus
	chanA          chan *dbus.Message
	chanB          chan *dbus.Message
	pendingAtoB    map[uint32]*pendingCall // Tracks calls from A to B
	pendingBtoA    map[uint32]*pendingCall // Tracks calls from B to A
	serviceOwnersA map[string]string       // Maps well-known names to unique owners on BUS A
	serviceOwnersB map[string]string       // Maps well-known names to unique owners on BUS B
}

func NewDBusProxy(host, port string) (DBusProxy, error) {
	var err error
	p := DBusProxy{
		chanA:          make(chan *dbus.Message, dbusBufferSize),
		chanB:          make(chan *dbus.Message, dbusBufferSize),
		pendingAtoB:    make(map[uint32]*pendingCall, 20),
		pendingBtoA:    make(map[uint32]*pendingCall, 20),
		serviceOwnersA: make(map[string]string, len(servicesOnBusA)+1),
		serviceOwnersB: make(map[string]string, len(servicesOnBusB)+1),
	}

	// Connect to BUS A (Docker) - session bus over TCP connection
	addr := fmt.Sprintf("tcp:host=%s,port=%s", host, port)
	if p.busA, err = dbus.Connect(addr); err != nil {
		return p, fmt.Errorf("failed to connect to Docker bus=%s: %w", addr, err)
	}
	p.serviceOwnersA[proxyServiceName] = string(p.busA.Names()[0])
	slog.Info("connected to Docker session D-Bus", "address", addr, "name", p.serviceOwnersA)

	// Connect to BUS B (Host) - standard local session bus
	if p.busB, err = dbus.ConnectSessionBus(); err != nil {
		return p, fmt.Errorf("failed to connect to host session bus: %w", err)
	}
	p.serviceOwnersB[proxyServiceName] = string(p.busB.Names()[0])
	slog.Info("connected to Host session D-Bus", "name", p.serviceOwnersB)

	return p, nil
}

func (p *DBusProxy) Close() {
	if p.busA != nil {
		p.busA.Close()
	}
	if p.busB != nil {
		p.busB.Close()
	}
	slog.Info("closed all D-Bus connections")
}

// Forward reply between buses using the appropriate pending map
func forwardReply(bus *dbus.Conn, msg *dbus.Message, pending map[uint32]*pendingCall, dir string) {
	// Extract reply serial from message headers
	frs, ok := msg.Headers[dbus.FieldReplySerial]
	if !ok {
		return
	}
	replySerial, ok := frs.Value().(uint32)
	if !ok {
		return
	}
	// Find the original call info
	call, ok := pending[replySerial]
	if !ok {
		return // Not a reply to something we forwarded
	}

	// Update the reply serial and destination to route back to original sender
	msg.Headers[dbus.FieldReplySerial] = dbus.MakeVariant(call.serial)
	msg.Headers[dbus.FieldDestination] = dbus.MakeVariant(call.sender)

	sender := ""
	if senderField, ok := msg.Headers[dbus.FieldSender]; ok {
		sender, _ = senderField.Value().(string)
	}
	l := slog.With(msg.Type.String(), dir, "sender", sender, "dest", call.sender, "serial", call.serial)
	l.Info("forwarding")

	// Send message to target bus using SendMessage for raw message forwarding
	if err := bus.SendMessage(msg); err != nil {
		l.Error("failed to forward", "error", err)
	}
	delete(pending, replySerial)
}

// Forward call between buses, checking against the service map and tracking the call
func forwardCall(bus *dbus.Conn, msg *dbus.Message, svc map[string]struct{}, svcOwners map[string]string, pending map[uint32]*pendingCall, dir string) {
	// Check if destination is one of our claimed services
	destField, ok := msg.Headers[dbus.FieldDestination]
	if !ok {
		return
	}
	dest, _ := destField.Value().(string)
	sender, _ := msg.Headers[dbus.FieldSender].Value().(string)
	member, _ := msg.Headers[dbus.FieldMember].Value().(string)

	path := ""
	if pathField, ok := msg.Headers[dbus.FieldPath]; ok {
		path = string(pathField.Value().(dbus.ObjectPath))
	}

	// Check if destination matches a well-known service name
	_, isWellKnown := svc[dest]

	// If destination is a unique name in sourceOwners, infer the service from object path
	if !isWellKnown {
		for wellKnown, owner := range svcOwners {
			if dest == owner {
				// If it's the proxy itself, infer from path; otherwise use the well-known name
				if wellKnown == proxyServiceName {
					if len(path) > 1 && path[0] == '/' {
						// Convert /org/freedesktop/Notifications -> org.freedesktop.Notifications
						inferredService := strings.ReplaceAll(path[1:], "/", ".")
						if _, ok := svc[inferredService]; ok {
							msg.Headers[dbus.FieldDestination] = dbus.MakeVariant(inferredService)
							isWellKnown = true
						}
					}
				} else {
					// Regular service - rewrite to well-known name
					msg.Headers[dbus.FieldDestination] = dbus.MakeVariant(wellKnown)
					isWellKnown = true
				}
				break
			}
		}
	}
	if !isWellKnown {
		return // Not for us
	}
	serial := msg.Serial() // Store the original serial so we can map the reply back

	l := slog.With("call", dir, "sender", sender, "dest", dest, "path", path, "member", member, "serial", serial)
	l.Info("forwarding")

	// Send message to target bus using SendMessage for raw message forwarding
	if err := bus.SendMessage(msg); err != nil {
		l.Error("failed to forward", "error", err)
		return
	}
	// Store pending call indexed by the new serial on target bus
	pending[msg.Serial()] = &pendingCall{created: time.Now(), serial: serial, sender: sender}
}

func (p *DBusProxy) Run() {
	p.busA.Eavesdrop(p.chanA)
	p.busB.Eavesdrop(p.chanB)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGTERM)

	// Cleanup ticker for orphaned pending calls
	cleanupTicker := time.NewTicker(5 * time.Minute)
	defer cleanupTicker.Stop()

	for {
		select {
		case sig := <-sigChan:
			slog.Info("received signal, shutting down", "signal", sig)
			return

		case <-cleanupTicker.C:
			now := time.Now()
			for serial, call := range p.pendingBtoA {
				if now.Sub(call.created) > 1*time.Minute {
					delete(p.pendingBtoA, serial)
					slog.Info("dropped orphaned call B->A", "serial", serial, "age", now.Sub(call.created))
				}
			}
			for serial, call := range p.pendingAtoB {
				if now.Sub(call.created) > 1*time.Minute {
					delete(p.pendingAtoB, serial)
					slog.Info("dropped orphaned call A->B", "serial", serial, "age", now.Sub(call.created))
				}
			}

		case msg, ok := <-p.chanA:
			if !ok {
				slog.Warn("BUS A channel closed")
				return
			}
			if msg == nil {
				continue
			}
			switch msg.Type {
			case dbus.TypeMethodCall:
				forwardCall(p.busB, msg, servicesOnBusA, p.serviceOwnersA, p.pendingAtoB, "A->B")
			case dbus.TypeMethodReply, dbus.TypeError:
				forwardReply(p.busB, msg, p.pendingBtoA, "A->B")
			}

		case msg, ok := <-p.chanB:
			if !ok {
				slog.Warn("BUS B channel closed")
				return
			}
			if msg == nil {
				continue
			}
			switch msg.Type {
			case dbus.TypeMethodCall:
				forwardCall(p.busA, msg, servicesOnBusB, p.serviceOwnersB, p.pendingBtoA, "B->A")
			case dbus.TypeMethodReply, dbus.TypeError:
				forwardReply(p.busA, msg, p.pendingAtoB, "B->A")
			}
		}
	}
}

// Helper to claim services on a specific bus and query their owners on the target bus
func claimServices(claimBus *dbus.Conn, targetBus *dbus.Conn, services map[string]struct{}, svcOwners map[string]string, busName string) error {
	for service := range services {
		reply, err := claimBus.RequestName(service, dbus.NameFlagDoNotQueue)
		if err != nil {
			return fmt.Errorf("failed to request name=%s on bus=%s: %w", service, busName, err)
		}
		if reply != dbus.RequestNameReplyPrimaryOwner {
			return fmt.Errorf("failed to request name=%s on bus=%s: reply=%s", service, busName, reply.String())
		}
		l := slog.With("bus", busName, "name", service)

		// Query the actual owner on the target bus
		var owner string
		if err := targetBus.BusObject().Call("org.freedesktop.DBus.GetNameOwner", 0, service).Store(&owner); err == nil && owner != "" {
			svcOwners[service] = owner
			l = l.With("target_owner", owner)
		}
		l.Info("claimed service")
	}
	return nil
}

func main() {
	if len(os.Args) < 3 {
		panic("missing required arguments - usage: dbus-proxy <host> <port>")
	}
	proxy, err := NewDBusProxy(os.Args[1], os.Args[2])
	if err != nil {
		proxy.Close()
		panic(err)
	}
	defer proxy.Close()

	if err := claimServices(proxy.busA, proxy.busB, servicesOnBusA, proxy.serviceOwnersA, "A"); err != nil {
		panic(err)
	}
	if err := claimServices(proxy.busB, proxy.busA, servicesOnBusB, proxy.serviceOwnersB, "B"); err != nil {
		panic(err)
	}
	proxy.Run()

	slog.Info("main loop finished, exiting")
}
