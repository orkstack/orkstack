package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

func testImage(t *testing.T, files ...*descriptorpb.FileDescriptorProto) *protoImage {
	t.Helper()
	img, err := buildProtoImage(&descriptorpb.FileDescriptorSet{File: files})
	if err != nil {
		t.Fatalf("buildProtoImage: %v", err)
	}
	return img
}

func testFile(name, pkg string) *descriptorpb.FileDescriptorProto {
	return &descriptorpb.FileDescriptorProto{
		Name:    proto.String(name),
		Package: proto.String(pkg),
		Syntax:  proto.String("proto3"),
	}
}

func testStringField(name string, num int32, jsonName string) *descriptorpb.FieldDescriptorProto {
	return &descriptorpb.FieldDescriptorProto{
		Name:     proto.String(name),
		Number:   proto.Int32(num),
		Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		Type:     descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
		JsonName: proto.String(jsonName),
	}
}

func testMessage(name string, fields ...*descriptorpb.FieldDescriptorProto) *descriptorpb.DescriptorProto {
	return &descriptorpb.DescriptorProto{Name: proto.String(name), Field: fields}
}

func testMethod(name, input, output string) *descriptorpb.MethodDescriptorProto {
	return &descriptorpb.MethodDescriptorProto{
		Name:       proto.String(name),
		InputType:  proto.String(input),
		OutputType: proto.String(output),
	}
}

func testService(name string, methods ...*descriptorpb.MethodDescriptorProto) *descriptorpb.ServiceDescriptorProto {
	return &descriptorpb.ServiceDescriptorProto{Name: proto.String(name), Method: methods}
}

// fakeBufScript writes a fake buf executable. buildArgs runs on `build -o`;
// breakingExit runs on `breaking`.
func fakeBufScript(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	p := filepath.Join(dir, "buf")
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func fakeBufAcceptingEdits() string {
	return `case "$1" in
build) : > "$3"; exit 0 ;;
breaking) exit 0 ;;
esac
exit 0
`
}

func writeFileT(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func newTestRoot(t *testing.T, removals, changelog, orker, served string) string {
	t.Helper()
	root := t.TempDir()
	writeFileT(t, filepath.Join(root, "scripts", "proto-removals.txt"), removals)
	writeFileT(t, filepath.Join(root, "CHANGELOG.md"), changelog)
	writeFileT(t, filepath.Join(root, "scripts", "orker-rpcs.txt"), orker)
	writeFileT(t, filepath.Join(root, "scripts", "engine-served-rpcs.txt"), served)
	return root
}

func runGitT(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = testGitEnv(os.Environ())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestFakeHelpersCompile(t *testing.T) { _ = fmt.Sprintf }
