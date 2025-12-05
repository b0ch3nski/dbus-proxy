# dbus-proxy

A D-Bus message router written in Golang with Lua configuration for forwarding and manipulating messages between
different buses.

## Features

Supports bidirectional forwarding of method calls and replies between any D-Bus buses. \
Configuration is written in Lua with a simple API for connecting to buses, setting up forward rules, and registering
message handlers.

D-Bus service names are automatically claimed on buses to intercept messages destined for forwarded services. \
Handlers can either observe messages (logging, metrics) or claim ownership and respond to calls with custom logic.

For implementation details, see [main.go](main.go).

## Usage

```sh
$ go run . config.lua
```

## Configuration

Lua configuration provides functions for connecting to buses and defining routing rules.

### API

**Connecting to buses:**
- `dbus.connectSessionBus()` - connect to user session bus
- `dbus.connectSystemBus()` - connect to system bus
- `dbus.connect(address)` - connect to custom D-Bus address

**Forwarding messages:**
- `dbus.forward({service, from, to})` - forward all messages for `service` from one bus to another

**Custom handlers:**
- `dbus.handle({bus, service, handler, claim})` - register Lua function to handle messages
  - `claim=false` - observe messages without claiming service (useful for logging)
  - `claim=true` - claim service name and handle all messages

Handler function receives message table with fields: `path`, `interface`, `member`, `sender`, `body`.

See [config.lua](config.lua) for a complete example.
