package main

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/godbus/dbus/v5"
	lua "github.com/yuin/gopher-lua"
)

const dbusBufferSize = 1000

type PendingCall struct {
	created time.Time
	serial  uint32
	sender  string
}

type Bus struct {
	name      string
	conn      *dbus.Conn
	ch        chan *dbus.Message
	uniqName  string            // our unique name on this bus (e.g., :1.42)
	svcOwners map[string]string // service->unique name on target bus
}

type ForwardRule struct {
	service string
	from    *Bus
	to      *Bus
}

type Handler struct {
	bus     *Bus
	service string
	lfunc   *lua.LFunction
	claim   bool // if true, claim service and handle messages; if false, just observe
}

type DBusProxy struct {
	lst          *lua.LState
	buses        []*Bus
	forwards     map[string]map[string]*ForwardRule          // bus      -> service -> rule
	handlers     map[string]map[string]*Handler              // bus      -> service -> handler
	pendingCalls map[string]map[*Bus]map[uint32]*PendingCall // from_bus -> to_bus  -> serial  -> call
}

func NewDBusProxy(configPath string) (*DBusProxy, error) {
	p := &DBusProxy{
		lst:          lua.NewState(),
		buses:        make([]*Bus, 0),
		forwards:     make(map[string]map[string]*ForwardRule),
		handlers:     make(map[string]map[string]*Handler),
		pendingCalls: make(map[string]map[*Bus]map[uint32]*PendingCall),
	}
	if err := p.handleLuaConfig(configPath); err != nil {
		p.Close()
		return nil, fmt.Errorf("failed to load config: %w", err)
	}
	return p, nil
}

func (p *DBusProxy) handleLuaConfig(configPath string) error {
	dbusModule := p.lst.NewTable()
	createBus := func(name string, conn *dbus.Conn) int {
		bus := &Bus{
			name:      name,
			conn:      conn,
			ch:        make(chan *dbus.Message, dbusBufferSize),
			uniqName:  string(conn.Names()[0]),
			svcOwners: make(map[string]string),
		}
		p.buses = append(p.buses, bus)
		slog.Info("connected", "bus_name", name, "unique_name", bus.uniqName)

		ud := p.lst.NewUserData()
		ud.Value = bus
		p.lst.SetMetatable(ud, p.lst.GetTypeMetatable("dbus_bus"))
		p.lst.Push(ud)
		return 1
	}

	// dbus.connect(address)
	p.lst.SetField(dbusModule, "connect", p.lst.NewFunction(func(L *lua.LState) int {
		addr := L.CheckString(1)
		conn, err := dbus.Connect(addr)
		if err != nil {
			L.RaiseError("failed to connect to addr=%s: %v", addr, err)
			return 0
		}
		return createBus(addr, conn)
	}))

	// dbus.connectSessionBus()
	p.lst.SetField(dbusModule, "connectSessionBus", p.lst.NewFunction(func(L *lua.LState) int {
		conn, err := dbus.ConnectSessionBus()
		if err != nil {
			L.RaiseError("failed to connect to session bus: %v", err)
			return 0
		}
		return createBus("session", conn)
	}))

	// dbus.connectSystemBus()
	p.lst.SetField(dbusModule, "connectSystemBus", p.lst.NewFunction(func(L *lua.LState) int {
		conn, err := dbus.ConnectSystemBus()
		if err != nil {
			L.RaiseError("failed to connect to system bus: %v", err)
			return 0
		}
		return createBus("system", conn)
	}))

	// dbus.forward({service, from, to})
	p.lst.SetField(dbusModule, "forward", p.lst.NewFunction(func(L *lua.LState) int {
		config := L.CheckTable(1)
		service := L.GetField(config, "service")
		fromUD := L.GetField(config, "from")
		toUD := L.GetField(config, "to")

		if service.Type() != lua.LTString {
			L.RaiseError("service must be a string")
			return 0
		}
		if fromUD.Type() != lua.LTUserData {
			L.RaiseError("from must be a bus")
			return 0
		}
		if toUD.Type() != lua.LTUserData {
			L.RaiseError("to must be a bus")
			return 0
		}
		rule := &ForwardRule{
			service: string(service.(lua.LString)),
			from:    fromUD.(*lua.LUserData).Value.(*Bus),
			to:      toUD.(*lua.LUserData).Value.(*Bus),
		}
		if p.forwards[rule.from.name] == nil {
			p.forwards[rule.from.name] = make(map[string]*ForwardRule)
		}
		p.forwards[rule.from.name][rule.service] = rule

		slog.Info("registered forward rule", "from_bus", rule.from.name, "to_bus", rule.to.name, "service", rule.service)
		return 0
	}))

	// dbus.handle({bus, service, handler, claim=false})
	p.lst.SetField(dbusModule, "handle", p.lst.NewFunction(func(L *lua.LState) int {
		config := L.CheckTable(1)
		busUD := L.GetField(config, "bus")
		service := L.GetField(config, "service")
		handler := L.GetField(config, "handler")
		claimVal := L.GetField(config, "claim")

		if busUD.Type() != lua.LTUserData {
			L.RaiseError("bus must be a bus")
			return 0
		}
		if service.Type() != lua.LTString {
			L.RaiseError("service must be a string")
			return 0
		}
		if handler.Type() != lua.LTFunction {
			L.RaiseError("handler must be a function")
			return 0
		}
		claim := false
		if claimVal.Type() == lua.LTBool {
			claim = bool(claimVal.(lua.LBool))
		}

		h := &Handler{
			bus:     busUD.(*lua.LUserData).Value.(*Bus),
			service: string(service.(lua.LString)),
			lfunc:   handler.(*lua.LFunction),
			claim:   claim,
		}
		if p.handlers[h.bus.name] == nil {
			p.handlers[h.bus.name] = make(map[string]*Handler)
		}
		p.handlers[h.bus.name][h.service] = h

		slog.Info("registered handler", "on_bus", h.bus.name, "service", h.service, "claim", claim)
		return 0
	}))

	p.lst.SetGlobal("dbus", dbusModule)
	p.lst.SetField(p.lst.NewTypeMetatable("dbus_bus"), "__index",
		p.lst.NewFunction(func(L *lua.LState) int { return 0 }))
	return p.lst.DoFile(configPath)
}

func (p *DBusProxy) tryLuaHandler(msg *dbus.Message, bus, svc string) bool {
	// Find matching handler
	handlers, ok := p.handlers[bus]
	if !ok {
		return false
	}
	h, ok := handlers[svc]
	if !ok {
		return false
	}

	// Build message table for Lua
	msgTable := p.lst.NewTable()
	if pathField, ok := msg.Headers[dbus.FieldPath]; ok {
		if path, ok := pathField.Value().(dbus.ObjectPath); ok {
			p.lst.SetField(msgTable, "path", lua.LString(string(path)))
		}
	}
	if ifaceField, ok := msg.Headers[dbus.FieldInterface]; ok {
		if iface, ok := ifaceField.Value().(string); ok {
			p.lst.SetField(msgTable, "interface", lua.LString(iface))
		}
	}
	if memberField, ok := msg.Headers[dbus.FieldMember]; ok {
		if member, ok := memberField.Value().(string); ok {
			p.lst.SetField(msgTable, "member", lua.LString(member))
		}
	}
	if senderField, ok := msg.Headers[dbus.FieldSender]; ok {
		if sender, ok := senderField.Value().(string); ok {
			p.lst.SetField(msgTable, "sender", lua.LString(sender))
		}
	}
	if len(msg.Body) > 0 {
		bodyTable := p.lst.NewTable()
		for i, v := range msg.Body {
			bodyTable.RawSetInt(i+1, lua.LString(fmt.Sprint(v)))
		}
		p.lst.SetField(msgTable, "body", bodyTable)
	}

	// Call Lua handler (no return value expected)
	if err := p.lst.CallByParam(lua.P{Fn: h.lfunc, NRet: 0, Protect: true}, msgTable); err != nil {
		slog.Error("lua handler error", "bus", h.bus.name, "service", h.service, "error", err)
		return false
	}

	// TODO: We should respond on claimed handlers - but it won't work on eavesdropped connections
	return h.claim
}

func (p *DBusProxy) findForwardRule(msg *dbus.Message, fromBus *Bus) *ForwardRule {
	destField, ok := msg.Headers[dbus.FieldDestination]
	if !ok {
		return nil
	}
	dest, ok := destField.Value().(string)
	if !ok {
		return nil
	}

	// Try direct lookup in index first, or check unique name matches
	if rules, ok := p.forwards[fromBus.name]; ok {
		// Direct match by service name
		if rule, ok := rules[dest]; ok {
			return rule
		}
		for _, rule := range rules {
			// Destination is our unique name on this bus
			if dest == fromBus.uniqName {
				msg.Headers[dbus.FieldDestination] = dbus.MakeVariant(rule.service)
				return rule
			}
			// Destination is unique name on target bus
			if owner, ok := fromBus.svcOwners[rule.service]; ok && owner == dest {
				msg.Headers[dbus.FieldDestination] = dbus.MakeVariant(rule.service)
				return rule
			}
		}
	}
	return nil
}

func (p *DBusProxy) forwardReply(msg *dbus.Message, bus string) {
	frs, ok := msg.Headers[dbus.FieldReplySerial]
	if !ok {
		return
	}
	replySerial, ok := frs.Value().(uint32)
	if !ok {
		return
	}
	// Find which bus this is a reply to
	toBusMap, ok := p.pendingCalls[bus]
	if !ok {
		return
	}

	for toBus, pending := range toBusMap {
		if call, ok := pending[replySerial]; ok {
			msg.Headers[dbus.FieldReplySerial] = dbus.MakeVariant(call.serial)
			msg.Headers[dbus.FieldDestination] = dbus.MakeVariant(call.sender)

			sender := ""
			if senderField, ok := msg.Headers[dbus.FieldSender]; ok {
				sender, _ = senderField.Value().(string)
			}
			l := slog.With(msg.Type.String(), call.serial, "from_bus", bus, "to_bus", toBus.name,
				"sender", sender, "dest", call.sender)
			l.Info("forwarding")

			if err := toBus.conn.SendMessage(msg); err != nil {
				l.Error("failed to forward", "error", err)
			}
			delete(pending, replySerial)
			return
		}
	}
}

func (p *DBusProxy) forwardCall(msg *dbus.Message, fromBus *Bus) {
	// Extract destination once for both handler check and forward rule lookup
	var dest string
	if destField, ok := msg.Headers[dbus.FieldDestination]; ok {
		dest, _ = destField.Value().(string)
		// First check if a claiming handler wants to handle this
		if p.tryLuaHandler(msg, fromBus.name, dest) {
			return // claiming handler handled it
		}
	}

	// Try to find forward rule
	rule := p.findForwardRule(msg, fromBus)
	if rule == nil {
		return
	}
	toBus := rule.to.name

	// Call observer handlers for this service (claim=false)
	p.tryLuaHandler(msg, fromBus.name, rule.service)

	serial, sender, member, path := msg.Serial(), "", "", ""
	if senderField, ok := msg.Headers[dbus.FieldSender]; ok {
		sender, _ = senderField.Value().(string)
	}
	if memberField, ok := msg.Headers[dbus.FieldMember]; ok {
		member, _ = memberField.Value().(string)
	}
	if pathField, ok := msg.Headers[dbus.FieldPath]; ok {
		if pathVal, ok := pathField.Value().(dbus.ObjectPath); ok {
			path = string(pathVal)
		}
	}
	l := slog.With("call", serial, "from_bus", fromBus.name, "to_bus", toBus, "sender", sender,
		"service", rule.service, "path", path, "member", member)
	l.Info("forwarding")

	if err := rule.to.conn.SendMessage(msg); err != nil {
		l.Error("failed to forward", "error", err)
		return
	}

	// Track pending call
	if p.pendingCalls[toBus] == nil {
		p.pendingCalls[toBus] = make(map[*Bus]map[uint32]*PendingCall)
	}
	if p.pendingCalls[toBus][fromBus] == nil {
		p.pendingCalls[toBus][fromBus] = make(map[uint32]*PendingCall, 20)
	}
	p.pendingCalls[toBus][fromBus][msg.Serial()] = &PendingCall{created: time.Now(), serial: serial, sender: sender}
}

func (p *DBusProxy) claimServices() error {
	allClaims := make(map[*Bus][]string)
	for _, rules := range p.forwards {
		for _, rule := range rules {
			allClaims[rule.from] = append(allClaims[rule.from], rule.service)
		}
	}
	for _, handlers := range p.handlers {
		for _, handler := range handlers {
			if handler.claim {
				allClaims[handler.bus] = append(allClaims[handler.bus], handler.service)
			}
		}
	}

	for bus, services := range allClaims {
		claimed := make(map[string]bool)
		for _, service := range services {
			if claimed[service] {
				continue
			}
			claimed[service] = true

			reply, err := bus.conn.RequestName(service, dbus.NameFlagDoNotQueue)
			if err != nil {
				return fmt.Errorf("failed to request name=%s on bus=%s: %w", service, bus.name, err)
			}
			if reply != dbus.RequestNameReplyPrimaryOwner {
				return fmt.Errorf("failed to request name=%s on bus=%s: reply=%s", service, bus.name, reply.String())
			}
			l := slog.With("bus", bus.name, "name", service)

			// Query owner on target bus (for forwards only)
			if rule, ok := p.forwards[bus.name][service]; ok {
				if _, cached := bus.svcOwners[service]; !cached {
					var owner string
					if err := rule.to.conn.BusObject().Call("org.freedesktop.DBus.GetNameOwner", 0, service).
						Store(&owner); err == nil && owner != "" {
						bus.svcOwners[service] = owner
					}
				}
				if owner := bus.svcOwners[service]; owner != "" {
					l = l.With("target_owner", owner)
				}
			}
			l.Info("claimed service")
		}
	}
	return nil
}

func (p *DBusProxy) Run() {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGTERM)

	// Cleanup ticker for orphaned pending calls
	cleanupTicker := time.NewTicker(5 * time.Minute)
	defer cleanupTicker.Stop()

	type busMessage struct {
		bus *Bus
		msg *dbus.Message
	}
	allBusMsg := make(chan busMessage, dbusBufferSize*len(p.buses))
	done := make(chan struct{}, len(p.buses))

	for _, bus := range p.buses {
		bus.conn.Eavesdrop(bus.ch)

		go func(b *Bus) {
			for msg := range b.ch {
				if msg != nil {
					allBusMsg <- busMessage{bus: b, msg: msg}
				}
			}
			slog.Error("bus disconnected, shutting down", "bus", b.name)
			done <- struct{}{}
		}(bus)
	}

	for {
		select {
		case sig := <-sigChan:
			slog.Info("received signal, shutting down", "signal", sig)
			return

		case <-done:
			return

		case <-cleanupTicker.C:
			now := time.Now()
			for fromBus, toBusMap := range p.pendingCalls {
				for toBus, pending := range toBusMap {
					for serial, call := range pending {
						if now.Sub(call.created) > 1*time.Minute {
							delete(pending, serial)
							slog.Info("dropped orphaned call", "from", fromBus, "to", toBus.name, "serial", serial,
								"age", now.Sub(call.created))
						}
					}
					if len(pending) == 0 {
						delete(toBusMap, toBus)
					}
				}
				if len(toBusMap) == 0 {
					delete(p.pendingCalls, fromBus)
				}
			}

		case bm := <-allBusMsg:
			switch bm.msg.Type {
			case dbus.TypeMethodCall:
				p.forwardCall(bm.msg, bm.bus)
			case dbus.TypeMethodReply, dbus.TypeError:
				p.forwardReply(bm.msg, bm.bus.name)
			}
		}
	}
}

func (p *DBusProxy) Close() {
	for _, bus := range p.buses {
		if bus.conn != nil {
			bus.conn.Close()
		}
	}
	slog.Info("closed all connections")

	if p.lst != nil {
		p.lst.Close()
	}
}

func main() {
	if len(os.Args) < 2 {
		panic("usage: dbus-proxy <config.lua>")
	}
	proxy, err := NewDBusProxy(os.Args[1])
	if err != nil {
		panic(err)
	}
	defer proxy.Close()

	if err := proxy.claimServices(); err != nil {
		panic(err)
	}
	proxy.Run()
	slog.Info("main loop finished, exiting")
}
