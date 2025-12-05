-- Example configuration

-- Connect to buses (mimics go-dbus API)
local bus_docker = dbus.connect("tcp:host=localhost,port=5556")
local bus_host = dbus.connectSessionBus()

-- Forward rules
dbus.forward({
    service = "com.microsoft.identity.broker1",
    from = bus_host,
    to = bus_docker
})
dbus.forward({
    service = "org.freedesktop.Notifications",
    from = bus_docker,
    to = bus_host
})

-- Observer handler
dbus.handle({
    bus = bus_docker,
    service = "org.freedesktop.Notifications",
    claim = false,
    handler = function(msg)
        print(string.format("[Notifications] %s.%s from %s", msg.interface or "?", msg.member or "?", msg.sender or "?"))
        if msg.body and msg.body[1] then
            print("  Body: " .. msg.body[1])
        end
    end
})

-- Custom handler that opens URLs in Microsoft Edge
dbus.handle({
    bus = bus_docker,
    service = "com.bochen.opener",
    claim = true,
    handler = function(msg)
        print(string.format("[Logger] %s.%s from %s", msg.interface or "?", msg.member or "?", msg.sender or "?"))
        if msg.body and msg.body[1] then
            local body = msg.body[1]
            print("  Body: " .. body)

            -- Check if body starts with http:// or https://
            if body:match("^https?://") then
                print("  Opening URL in Microsoft Edge: " .. body)
                os.execute("microsoft-edge-stable '" .. body .. "' &")
            end
        end
    end
})
