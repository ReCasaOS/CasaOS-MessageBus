package common

// MessageBusVersion is this component's own version. The release build stamps it with the tag
// it builds (-X, in .github/workflows/release.yml); an unstamped build says 0.0.0-dev.
var MessageBusVersion = "0.0.0-dev"

const (
	MessageBusServiceName = "message-bus"

	MessageBusSourceID      = "message-bus"
	MessageBusHeartbeatName = "message-bus:heartbeat"
)
