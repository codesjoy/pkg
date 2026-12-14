// Copyright 2022 The codesjoy Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"fmt"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	reasonv1 "github.com/codesjoy/pkg/proto/codesjoy/reason/v1"
)

func BenchmarkGenerate(b *testing.B) {
	for _, tc := range []struct {
		name                 string
		files, enums, values int
		annotated            bool
	}{
		{"Skipped", 1, 1, 4, false},
		{"Single", 1, 1, 4, true},
		{"Files", 16, 1, 4, true},
		{"Enums", 1, 16, 4, true},
		{"Values", 1, 1, 256, true},
	} {
		files := benchmarkFiles(b, tc.files, tc.enums, tc.values, tc.annotated)
		for _, stage := range []string{"Emit", "Response"} {
			b.Run(stage+"/"+tc.name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					// Reuse parsed descriptors, never previously generated output.
					gen := &protogen.Plugin{Files: files}
					if err := generateFiles(gen); err != nil {
						b.Fatal(err)
					}
					if stage == "Response" {
						if msg := gen.Response().GetError(); msg != "" {
							b.Fatal(msg)
						}
					}
				}
			})
		}
	}
}

func benchmarkFiles(b *testing.B, files, enums, values int, annotated bool) []*protogen.File {
	b.Helper()
	var names []string
	var descriptors []*descriptorpb.FileDescriptorProto
	for i := range files {
		name := fmt.Sprintf("file%d.proto", i)
		file := newTestFile(name)
		file.EnumType = nil
		for j := range enums {
			enum := newReasonEnum(fmt.Sprintf("Reason%d_%d", i, j))
			enum.Value = nil
			if annotated {
				proto.SetExtension(enum.Options, reasonv1.E_DefaultReason, int32(1))
			}
			for k := range values {
				v := &descriptorpb.EnumValueDescriptorProto{
					Name:    proto.String(fmt.Sprintf("VALUE_%d_%d_%d", i, j, k)),
					Number:  proto.Int32(int32(k)),
					Options: &descriptorpb.EnumValueOptions{},
				}
				if annotated {
					proto.SetExtension(v.Options, reasonv1.E_Code, code.Code_NOT_FOUND)
				}
				enum.Value = append(enum.Value, v)
			}
			file.EnumType = append(file.EnumType, enum)
		}
		names = append(names, name)
		descriptors = append(descriptors, file)
	}
	gen, err := newTestPluginWithFiles(names, descriptors)
	if err != nil {
		b.Fatal(err)
	}
	return gen.Files
}
