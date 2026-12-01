package harness

import (
	"fmt"
	"os"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	vennv1 "poc/gen/venn/v1"
)

// defaultAlgorithm is the join algorithm every run the tests create names
// unless VENN_E2E_ALGORITHM names another.
const defaultAlgorithm = "sort_merge"

// algorithmOneof is JoinAlgorithm's oneof, whose members are the
// algorithms.
func algorithmOneof() protoreflect.OneofDescriptor {
	return (&vennv1.JoinAlgorithm{}).ProtoReflect().Descriptor().Oneofs().ByName("algorithm")
}

// ParseAlgorithm returns a JoinAlgorithm naming the algorithm name, the
// name of a member of JoinAlgorithm's oneof such as "sort_merge", with its
// default settings: an empty settings message.
func ParseAlgorithm(name string) (*vennv1.JoinAlgorithm, error) {
	fd := algorithmOneof().Fields().ByName(protoreflect.Name(name))
	if fd == nil {
		return nil, fmt.Errorf("%q is not a join algorithm; the proto has %s", name, strings.Join(Algorithms(), ", "))
	}
	ja := &vennv1.JoinAlgorithm{}
	m := ja.ProtoReflect()
	m.Set(fd, protoreflect.ValueOfMessage(m.NewField(fd).Message()))
	return ja, nil
}

// Algorithms returns the name of every join algorithm, every member of
// JoinAlgorithm's oneof, in the order the proto declares them.
func Algorithms() []string {
	fields := algorithmOneof().Fields()
	names := make([]string, fields.Len())
	for i := range names {
		names[i] = string(fields.Get(i).Name())
	}
	return names
}

// AlgorithmOf returns the name of the algorithm ja names, or "" if it
// names none.
func AlgorithmOf(ja *vennv1.JoinAlgorithm) string {
	if ja == nil {
		return ""
	}
	fd := ja.ProtoReflect().WhichOneof(algorithmOneof())
	if fd == nil {
		return ""
	}
	return string(fd.Name())
}

// algorithmFromEnv returns the algorithm VENN_E2E_ALGORITHM names, or
// defaultAlgorithm if it is unset.
func algorithmFromEnv() (*vennv1.JoinAlgorithm, error) {
	name := os.Getenv("VENN_E2E_ALGORITHM")
	if name == "" {
		name = defaultAlgorithm
	}
	return ParseAlgorithm(name)
}

// Algorithm returns the name of the join algorithm every run the tests
// create names: VENN_E2E_ALGORITHM, or sort_merge by default.
func Algorithm() string { return AlgorithmOf(env.algorithm) }

// CreateRunRequest returns a CreateRunRequest naming Algorithm, with its
// default settings.
func CreateRunRequest() *vennv1.CreateRunRequest {
	return &vennv1.CreateRunRequest{JoinAlgorithm: proto.CloneOf(env.algorithm)}
}
