package bridge

// DefaultBuildVersion is used when the CLI does not inject a release version.
const DefaultBuildVersion = "v0.0.0-dev"

// BuildVersion is the version reported by all bridge hello and health responses.
// Configure it before starting bridge workers.
var BuildVersion = DefaultBuildVersion

// SetBuildVersion configures the bridge version at startup. Empty values restore
// the development default, including for callers using core without the CLI.
func SetBuildVersion(version string) {
	if version == "" {
		version = DefaultBuildVersion
	}
	BuildVersion = version
}
