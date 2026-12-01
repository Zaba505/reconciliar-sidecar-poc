// Command venn-sidecar is the Venn sidecar: it classifies every key of two
// datasets as left only, right only or both.
package main

import (
	"github.com/z5labs/humus"

	"poc/internal/app"
)

func main() {
	humus.Main(app.Init, humus.WithTelemetry(app.Telemetry))
}
