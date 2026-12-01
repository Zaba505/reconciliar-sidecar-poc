package measure

import (
	"encoding/json"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// ReportKey is the log attribute that carries a run report: the
// SealReport in "run sealed", and the ClassifyReport in "classify
// finished".
const ReportKey = "venn.report"

// LogValue returns m as a log value: a group of its fields, each named by
// its field's name in venn.proto, so that the names change only as the
// messages do, which proto's compatibility rules already forbid. Every
// plain scalar field of a set message is there, zero or not; a field with
// presence, such as a message, is there when it is set, and a map or a
// repeated field when it isn't empty. A message is a group, a map a group
// of its keys, and a repeated field a list. Numbers keep their types, so
// that a reader of the logs need not parse them, except where the log can't
// hold them: a uint64 above MaxInt64 is a decimal string, and a NaN or an
// infinity is "NaN", "Infinity" or "-Infinity", as protojson writes them.
// So the group read back as JSON is the message's JSON form (ReadLogValue),
// and so is the record the sidecar writes.
func LogValue(m proto.Message) slog.Value {
	return messageValue(m.ProtoReflect())
}

func messageValue(m protoreflect.Message) slog.Value {
	fields := m.Descriptor().Fields()
	attrs := make([]slog.Attr, 0, fields.Len())
	for i := range fields.Len() {
		fd := fields.Get(i)
		// A scalar in a oneof, or with explicit presence, is there when set.
		optional := fd.IsMap() || fd.IsList() || fd.Message() != nil || fd.HasPresence()
		if optional && !m.Has(fd) {
			continue
		}
		attrs = append(attrs, slog.Attr{Key: string(fd.Name()), Value: fieldValue(fd, m.Get(fd))})
	}
	return slog.GroupValue(attrs...)
}

func fieldValue(fd protoreflect.FieldDescriptor, v protoreflect.Value) slog.Value {
	switch {
	case fd.IsMap():
		var attrs []slog.Attr
		v.Map().Range(func(k protoreflect.MapKey, mv protoreflect.Value) bool {
			attrs = append(attrs, slog.Attr{Key: k.String(), Value: scalarValue(fd.MapValue(), mv)})
			return true
		})
		slices.SortFunc(attrs, func(a, b slog.Attr) int { return strings.Compare(a.Key, b.Key) })
		return slog.GroupValue(attrs...)
	case fd.IsList():
		l := v.List()
		items := make([]any, l.Len())
		for i := range items {
			items[i] = scalarValue(fd, l.Get(i)).Any()
		}
		return slog.AnyValue(items)
	default:
		return scalarValue(fd, v)
	}
}

func scalarValue(fd protoreflect.FieldDescriptor, v protoreflect.Value) slog.Value {
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return messageValue(v.Message())
	case protoreflect.BoolKind:
		return slog.BoolValue(v.Bool())
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind,
		protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return slog.Int64Value(v.Int())
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind, protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		// The OpenTelemetry bridge makes a uint64 above MaxInt64 a float,
		// which loses its low digits, so it goes as protojson writes it.
		if u := v.Uint(); u > math.MaxInt64 {
			return slog.StringValue(strconv.FormatUint(u, 10))
		}
		return slog.Uint64Value(v.Uint())
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		// JSON has no NaN or infinities, so they go as protojson writes them.
		switch f := v.Float(); {
		case math.IsNaN(f):
			return slog.StringValue("NaN")
		case math.IsInf(f, 1):
			return slog.StringValue("Infinity")
		case math.IsInf(f, -1):
			return slog.StringValue("-Infinity")
		default:
			return slog.Float64Value(f)
		}
	case protoreflect.StringKind:
		return slog.StringValue(v.String())
	case protoreflect.BytesKind:
		return slog.AnyValue(v.Bytes())
	case protoreflect.EnumKind:
		if ev := fd.Enum().Values().ByNumber(v.Enum()); ev != nil {
			return slog.StringValue(string(ev.Name()))
		}
		return slog.Int64Value(int64(v.Enum()))
	}
	return slog.AnyValue(v.Interface())
}

// ReadLogValue reads a log value LogValue returned back into m, as a
// reader of the logs would: through its JSON form.
func ReadLogValue(v slog.Value, m proto.Message) error {
	b, err := json.Marshal(plain(v))
	if err != nil {
		return err
	}
	return protojson.Unmarshal(b, m)
}

// plain returns v as the plain Go value encoding/json writes as JSON.
func plain(v slog.Value) any {
	v = v.Resolve()
	switch v.Kind() {
	case slog.KindGroup:
		out := map[string]any{}
		for _, a := range v.Group() {
			out[a.Key] = plain(a.Value)
		}
		return out
	case slog.KindAny:
		if items, ok := v.Any().([]any); ok {
			out := make([]any, len(items))
			for i, item := range items {
				out[i] = plain(slog.AnyValue(item))
			}
			return out
		}
	}
	return v.Any()
}
