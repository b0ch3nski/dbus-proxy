package main

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/godbus/dbus/v5"
)

// Channel size for D-Bus message handling
const dbusBufferSize = 1000

// Services that need to be proxied between Docker (BUS A) and Host (BUS B)
var proxiedServices = map[string]struct{}{
	"com.microsoft.identity.broker1":       {},
	"com.microsoft.identity.devicebroker1": {},
}

type pendingCall struct {
	created time.Time
	serial  uint32
	sender  string
}

type DBusProxy struct {
	busA    *dbus.Conn // Docker session bus
	busB    *dbus.Conn // Host session bus
	chanA   chan *dbus.Message
	chanB   chan *dbus.Message
	pending map[uint32]*pendingCall
}

func NewDBusProxy(host, port string) (*DBusProxy, error) {
	// Connect to BUS A (Docker) - session bus over TCP connection
	addr := fmt.Sprintf("tcp:host=%s,port=%s", host, port)
	busA, err := dbus.Dial(addr)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Docker bus=%s: %w", addr, err)
	}
	if err := busA.Auth(nil); err != nil {
		busA.Close()
		return nil, fmt.Errorf("failed to auth to Docker bus=%s: %w", addr, err)
	}
	if err := busA.Hello(); err != nil {
		busA.Close()
		return nil, fmt.Errorf("failed to hello Docker bus=%s: %w", addr, err)
	}
	slog.Info("connected to Docker session D-Bus", "address", addr)

	// Connect to BUS B (Host) - standard local session bus
	busB, err := dbus.ConnectSessionBus()
	if err != nil {
		busA.Close()
		return nil, fmt.Errorf("failed to connect to host session bus: %w", err)
	}
	slog.Info("connected to Host session D-Bus")

	return &DBusProxy{
		busA:    busA,
		busB:    busB,
		chanA:   make(chan *dbus.Message, dbusBufferSize),
		chanB:   make(chan *dbus.Message, dbusBufferSize),
		pending: make(map[uint32]*pendingCall, 20),
	}, nil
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

// Claim all proxied service names on BUS B so we receive their messages directly
func (p *DBusProxy) ClaimServiceNames() error {
	for service := range proxiedServices {
		reply, err := p.busB.RequestName(service, dbus.NameFlagDoNotQueue)
		if err != nil {
			return fmt.Errorf("failed to request name=%s: %w", service, err)
		}
		if reply != dbus.RequestNameReplyPrimaryOwner {
			return fmt.Errorf("failed to request name=%s: not primary owner: reply=%d", service, reply)
		}
		slog.Info("claimed service on BUS B", "name", service)
	}
	return nil
}

// Setup message reception on both buses
func (p *DBusProxy) SetupMessageHandling() error {
	// On BUS A, we need to eavesdrop to catch replies coming back from real services
	for _, msgType := range []string{"method_call", "method_return", "error", "signal"} {
		rule := fmt.Sprintf("eavesdrop='true',type='%s'", msgType)
		call := p.busA.BusObject().Call("org.freedesktop.DBus.AddMatch", 0, rule)
		if call.Err != nil {
			return fmt.Errorf("failed to add eavesdrop rule match on BUS A: %w", call.Err)
		}
	}
	p.busA.Eavesdrop(p.chanA)
	slog.Info("message handling enabled on BUS A")

	// On BUS B, we're the service owner, so we'll receive messages directly
	// No need for eavesdropping - just register to receive our messages
	p.busB.Eavesdrop(p.chanB)
	slog.Info("message handling enabled on BUS B")

	return nil
}

// Get reply serial from message headers
func getReplySerial(msg *dbus.Message) (uint32, bool) {
	if field, ok := msg.Headers[dbus.FieldReplySerial]; ok {
		if serial, ok := field.Value().(uint32); ok {
			return serial, true
		}
	}
	return 0, false
}

// Forward message from BUS A (reply from real service) to BUS B (to original caller)
func (p *DBusProxy) forwardAtoB(msg *dbus.Message) {
	// We only care about replies/errors coming back from the real service
	if msg.Type != dbus.TypeMethodReply && msg.Type != dbus.TypeError {
		return
	}
	// Check if this is a reply to a message we forwarded
	replySerial, ok := getReplySerial(msg)
	if !ok {
		return
	}
	// Find the original call info
	call, ok := p.pending[replySerial]
	if !ok {
		return // Not a reply to something we forwarded
	}

	// Update the reply serial and destination to route back to original sender
	msg.Headers[dbus.FieldReplySerial] = dbus.MakeVariant(call.serial)
	msg.Headers[dbus.FieldDestination] = dbus.MakeVariant(call.sender)

	// Extract fields for logging
	sender := ""
	if senderField, ok := msg.Headers[dbus.FieldSender]; ok {
		sender = senderField.Value().(string)
	}
	l := slog.With("sender", sender, "replySerial", call.serial, "type", msg.Type)
	l.Info("forwarding reply A->B")

	// Send message to BUS B using SendMessage for raw message forwarding
	if err := p.busB.SendMessage(msg); err != nil {
		l.Error("failed to forward A->B", "error", err)
	}
	delete(p.pending, replySerial)
}

// Forward message from BUS B (from real Host) to BUS A (to proxied service)
func (p *DBusProxy) forwardBtoA(msg *dbus.Message) {
	// We only forward method calls from BUS B to BUS A
	if msg.Type != dbus.TypeMethodCall {
		return
	}

	// Check if destination is one of our proxied services
	destField, ok := msg.Headers[dbus.FieldDestination]
	if !ok {
		return
	}
	dest := destField.Value().(string)

	if _, ok := proxiedServices[dest]; !ok {
		return
	}

	// Store the original serial so we can map the reply back
	serial := msg.Serial()

	// Extract fields for logging and tracking
	sender := ""
	if senderField, ok := msg.Headers[dbus.FieldSender]; ok {
		sender = senderField.Value().(string)
	}
	path := ""
	if pathField, ok := msg.Headers[dbus.FieldPath]; ok {
		path = string(pathField.Value().(dbus.ObjectPath))
	}
	member := ""
	if memberField, ok := msg.Headers[dbus.FieldMember]; ok {
		member = memberField.Value().(string)
	}
	l := slog.With("sender", sender, "dest", dest, "path", path, "member", member, "serial", serial)
	l.Info("forwarding call B->A")

	// Send message to BUS A using SendMessage for raw message forwarding
	if err := p.busA.SendMessage(msg); err != nil {
		l.Error("failed to forward B->A", "error", err)
		return
	}
	// Store pending call indexed by the new serial on BUS A
	p.pending[msg.Serial()] = &pendingCall{created: time.Now(), serial: serial, sender: sender}
}

func (p *DBusProxy) Run() {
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
			for serial, call := range p.pending {
				if now.Sub(call.created) > 1*time.Minute {
					delete(p.pending, serial)
					slog.Info("dropped orphaned pending call", "serial", serial, "age", now.Sub(call.created))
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
			p.forwardAtoB(msg)

		case msg, ok := <-p.chanB:
			if !ok {
				slog.Warn("BUS B channel closed")
				return
			}
			if msg == nil {
				continue
			}
			p.forwardBtoA(msg)
		}
	}
}

func main() {
	if len(os.Args) < 3 {
		panic("missing required arguments - usage: dbus-proxy <host> <port>")
	}
	proxy, err := NewDBusProxy(os.Args[1], os.Args[2])
	if err != nil {
		panic(err)
	}
	defer proxy.Close()

	if err := proxy.ClaimServiceNames(); err != nil {
		panic(err)
	}
	if err := proxy.SetupMessageHandling(); err != nil {
		panic(err)
	}
	proxy.Run()

	slog.Info("main loop finished, exiting")
}
