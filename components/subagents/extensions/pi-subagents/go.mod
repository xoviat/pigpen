module github.com/MichaelKinsy/pigpen/pi-subagents

go 1.27.0

replace github.com/MichaelKinsy/pigpen/components/pitui => ../../../pitui

require (
	// PiG resolves this requirement to the version-matched staged SDK at build time.
	github.com/MichaelKinsy/PiG/extensions/sdk v0.9.0
	// The shared pi-tui subset (components/pitui), found through go.work in this directory; the replace resolves it
	// from the working tree so the v0.0.0 requirement never reaches the proxy.
	github.com/MichaelKinsy/pigpen/components/pitui v0.0.0
	github.com/Pi-in-Go/PiG v0.9.6
)

require (
	github.com/Pi-in-Go/PiG/extensions/sdk v0.9.6 // indirect
	github.com/clipperhouse/uax29/v2 v2.7.0 // indirect
	github.com/dlclark/regexp2 v1.12.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
)
