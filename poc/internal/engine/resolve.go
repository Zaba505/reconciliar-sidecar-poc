package engine

import (
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// SettingError is a setting of an algorithm that the sidecar refuses: one
// out of range, or a field of the settings message it doesn't know. It is
// an INVALID_REQUEST once CreateRun carries the settings (#25).
type SettingError struct {
	// Algorithm is the algorithm's name, and Field the setting's: its name,
	// or, for a field the sidecar doesn't know, its number.
	Algorithm, Field string
	// Reason says what is wrong with it.
	Reason string
}

func (e *SettingError) Error() string {
	return fmt.Sprintf("%s settings: field %s %s", e.Algorithm, e.Field, e.Reason)
}

// CheckUnknown returns a *SettingError naming the first field of settings,
// the settings message of algorithm, that the sidecar doesn't know, by its
// number, or nil if it has none. In proto3 such a field, which a newer
// client may send, arrives as an unknown field that would otherwise be
// dropped, running the run on settings other than those the client named
// (docs/proposal/v2/api.md, "Unknown settings are rejected, not ignored").
func CheckUnknown(algorithm string, settings proto.Message) error {
	b := settings.ProtoReflect().GetUnknown()
	if len(b) == 0 {
		return nil
	}
	num, _, n := protowire.ConsumeTag(b)
	if n < 0 {
		return &SettingError{Algorithm: algorithm, Field: "?", Reason: "is malformed"}
	}
	return &SettingError{Algorithm: algorithm, Field: fmt.Sprint(int32(num)), Reason: "is unknown to this sidecar"}
}
