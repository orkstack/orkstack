package api

import (
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	_ "google.golang.org/protobuf/types/known/anypb"
	_ "google.golang.org/protobuf/types/known/structpb"
)

// reservedFixture is a message-local proto schema, built at test time, for
// the reserved-name and reserved-number paths no shipped message yet has:
// both the proto name and the camelCase JSON name reserved on one message, a
// repeated nested message, map values of message and enum type, a reserved
// enum name and number, and Any and Struct fields.
type reservedFixture struct {
	file    protoreflect.FileDescriptor
	root    protoreflect.MessageDescriptor
	child   protoreflect.MessageDescriptor
	grant   protoreflect.MessageDescriptor
	mapRule protoreflect.MessageDescriptor
	mode    protoreflect.EnumDescriptor
	method  protoreflect.MethodDescriptor
}

func protoField(name string, number int32, typ descriptorpb.FieldDescriptorProto_Type) *descriptorpb.FieldDescriptorProto {
	return &descriptorpb.FieldDescriptorProto{
		Name:     proto.String(name),
		Number:   proto.Int32(number),
		Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		Type:     typ.Enum(),
		JsonName: proto.String(jsonFieldName(name)),
	}
}

func messageField(name string, number int32, typeName string, repeated bool) *descriptorpb.FieldDescriptorProto {
	f := protoField(name, number, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE)
	f.TypeName = proto.String(typeName)
	if repeated {
		f.Label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
	}
	return f
}

func enumField(name string, number int32, typeName string, repeated bool) *descriptorpb.FieldDescriptorProto {
	f := protoField(name, number, descriptorpb.FieldDescriptorProto_TYPE_ENUM)
	f.TypeName = proto.String(typeName)
	if repeated {
		f.Label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
	}
	return f
}

func jsonFieldName(name string) string {
	parts := strings.Split(name, "_")
	for i := 1; i < len(parts); i++ {
		if parts[i] != "" {
			parts[i] = strings.ToUpper(parts[i][:1]) + parts[i][1:]
		}
	}
	return strings.Join(parts, "")
}

func mapEntry(name, valueType string, valueIsEnum bool) *descriptorpb.DescriptorProto {
	value := protoField("value", 2, descriptorpb.FieldDescriptorProto_TYPE_ENUM)
	if !valueIsEnum {
		value.Type = descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum()
	}
	value.TypeName = proto.String(valueType)
	return &descriptorpb.DescriptorProto{
		Name:    proto.String(name),
		Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
		Field:   []*descriptorpb.FieldDescriptorProto{protoField("key", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING), value},
	}
}

func repeatedField(f *descriptorpb.FieldDescriptorProto) *descriptorpb.FieldDescriptorProto {
	f.Label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
	return f
}

func oneofField(f *descriptorpb.FieldDescriptorProto) *descriptorpb.FieldDescriptorProto {
	f.OneofIndex = proto.Int32(0)
	return f
}

// reservedFixtureBuilder is what newReservedFixture needs from *testing.T and
// *testing.F.
type reservedFixtureBuilder interface {
	Helper()
	Fatal(args ...any)
	Fatalf(format string, args ...any)
}

func newReservedFixture(t reservedFixtureBuilder) *reservedFixture {
	t.Helper()
	fdp := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("reserved_fixture.proto"),
		Package:    proto.String("orkstack.api.test"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"google/protobuf/any.proto", "google/protobuf/struct.proto"},
		EnumType: []*descriptorpb.EnumDescriptorProto{{
			Name: proto.String("OldMode"),
			Value: []*descriptorpb.EnumValueDescriptorProto{
				{Name: proto.String("OLD_MODE_UNSPECIFIED"), Number: proto.Int32(0)},
				{Name: proto.String("OLD_MODE_KEEP"), Number: proto.Int32(1)},
			},
			// Enum reserved ranges are inclusive at both ends.
			ReservedRange: []*descriptorpb.EnumDescriptorProto_EnumReservedRange{
				{Start: proto.Int32(2), End: proto.Int32(2)},
				{Start: proto.Int32(5), End: proto.Int32(7)},
			},
			ReservedName: []string{"OLD_MODE_CHANGED"},
		}},
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("Fixture"),
				Field: []*descriptorpb.FieldDescriptorProto{
					messageField("child", 1, ".orkstack.api.test.Fixture.Child", false),
					messageField("children", 2, ".orkstack.api.test.Fixture.Child", true),
					messageField("grant", 3, ".orkstack.api.test.Grant", false),
					repeatedField(messageField("grants", 4, ".orkstack.api.test.Fixture.GrantsEntry", false)),
					messageField("rule", 5, ".orkstack.api.test.MapRule", false),
					repeatedField(messageField("rules", 6, ".orkstack.api.test.Fixture.RulesEntry", false)),
					enumField("state", 7, ".orkstack.api.test.OldMode", false),
					enumField("states", 8, ".orkstack.api.test.OldMode", true),
					repeatedField(messageField("modes", 9, ".orkstack.api.test.Fixture.ModesEntry", false)),
					messageField("any_payload", 10, ".google.protobuf.Any", false),
					messageField("data", 11, ".google.protobuf.Struct", false),
					oneofField(enumField("alt_state", 12, ".orkstack.api.test.OldMode", false)),
					oneofField(enumField("alt_other", 13, ".orkstack.api.test.OldMode", false)),
				},
				OneofDecl: []*descriptorpb.OneofDescriptorProto{{Name: proto.String("alternates")}},
				NestedType: []*descriptorpb.DescriptorProto{
					{
						Name: proto.String("Child"),
						Field: []*descriptorpb.FieldDescriptorProto{
							protoField("id", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING),
							enumField("state", 2, ".orkstack.api.test.OldMode", false),
							enumField("states", 3, ".orkstack.api.test.OldMode", true),
							messageField("child", 4, ".orkstack.api.test.Fixture.Child", false),
							messageField("any_payload", 5, ".google.protobuf.Any", false),
							messageField("data", 6, ".google.protobuf.Struct", false),
						},
						ReservedRange: []*descriptorpb.DescriptorProto_ReservedRange{{Start: proto.Int32(20), End: proto.Int32(26)}},
						ReservedName:  []string{"from_seq", "fromSeq", "plugin", "wake_at"},
					},
					mapEntry("GrantsEntry", ".orkstack.api.test.Grant", false),
					mapEntry("RulesEntry", ".orkstack.api.test.MapRule", false),
					mapEntry("ModesEntry", ".orkstack.api.test.OldMode", true),
				},
				ReservedRange: []*descriptorpb.DescriptorProto_ReservedRange{{Start: proto.Int32(20), End: proto.Int32(31)}},
				ReservedName:  []string{"from_seq", "fromSeq", "gone"},
			},
			{
				Name: proto.String("Grant"),
				Field: []*descriptorpb.FieldDescriptorProto{
					protoField("name", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING),
				},
				ReservedRange: []*descriptorpb.DescriptorProto_ReservedRange{{Start: proto.Int32(20), End: proto.Int32(21)}},
				ReservedName:  []string{"from_seq", "fromSeq"},
			},
			{
				Name: proto.String("MapRule"),
				Field: []*descriptorpb.FieldDescriptorProto{
					protoField("field", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING),
				},
				ReservedRange: []*descriptorpb.DescriptorProto_ReservedRange{{Start: proto.Int32(20), End: proto.Int32(21)}},
				ReservedName:  []string{"old_rule", "oldRule"},
			},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{{
			Name: proto.String("FixtureService"),
			Method: []*descriptorpb.MethodDescriptorProto{{
				Name:            proto.String("Stream"),
				InputType:       proto.String(".orkstack.api.test.Fixture"),
				OutputType:      proto.String(".orkstack.api.test.Fixture"),
				ServerStreaming: proto.Bool(true),
			}},
		}},
	}
	file, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatalf("build reserved fixture descriptor: %v", err)
	}
	fixture := &reservedFixture{
		file:    file,
		root:    file.Messages().ByName("Fixture"),
		child:   file.Messages().ByName("Fixture").Messages().ByName("Child"),
		grant:   file.Messages().ByName("Grant"),
		mapRule: file.Messages().ByName("MapRule"),
		mode:    file.Enums().ByName("OldMode"),
		method:  file.Services().ByName("FixtureService").Methods().ByName("Stream"),
	}
	if fixture.root == nil || fixture.child == nil || fixture.grant == nil || fixture.mapRule == nil || fixture.mode == nil || fixture.method == nil {
		t.Fatal("reserved fixture schema is incomplete")
	}
	return fixture
}

// newMessage returns a new dynamic message for md.
func (f *reservedFixture) newMessage(md protoreflect.MessageDescriptor) *dynamicpb.Message {
	return dynamicpb.NewMessage(md)
}

// wireField appends one length-delimited field to b.
func appendWireBytes(b []byte, number int, value []byte) []byte {
	b = appendVarint(b, uint64(number)<<3|2)
	return appendBytes(b, value)
}

func appendWireVarint(b []byte, number int, value uint64) []byte {
	b = appendVarint(b, uint64(number)<<3)
	return appendVarint(b, value)
}

func appendVarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

func appendBytes(b, value []byte) []byte {
	b = appendVarint(b, uint64(len(value)))
	return append(b, value...)
}
