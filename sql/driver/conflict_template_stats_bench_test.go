//go:build !norepl

package driver

import (
	"testing"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func BenchmarkSota8EncodeDecodeConflictTemplate(b *testing.B) {
	action := &sqlast.InsertConflictUpdate{
		Assignments: []sqlast.UpdateAssignment{
			{Column: "qty", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 0}},
			{Column: "price", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 1}},
			{Column: "status", Value: sqlast.Operand{Kind: sqlast.OperandString, Text: "active"}},
			{Column: "note", Value: sqlast.Operand{Kind: sqlast.OperandExcluded, Text: "note"}},
		},
	}
	paramTypes := []query.ParameterType{query.ParameterTypeUnspecified, query.ParameterTypeUnspecified}
	b.ReportAllocs()
	for b.Loop() {
		tpl, _, err := encodeConflictTemplate(action, paramTypes)
		if err != nil {
			b.Fatal(err)
		}
		got, _, err := decodeConflictTemplate(tpl)
		if err != nil || len(got.Assignments) != 4 {
			b.Fatal(len(got.Assignments), err)
		}
	}
}

func BenchmarkSota8EncodeReplicatedConflictProgram(b *testing.B) {
	action := &sqlast.InsertConflictUpdate{
		Assignments: []sqlast.UpdateAssignment{
			{Column: "qty", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 0}},
			{Column: "price", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 1}},
			{Column: "tag", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 2}},
		},
	}
	args := []any{int64(7), int64(42), "blue"}
	paramTypes := []query.ParameterType{query.ParameterTypeUnspecified, query.ParameterTypeUnspecified, query.ParameterTypeText}
	b.ReportAllocs()
	for b.Loop() {
		prog, err := EncodeReplicatedConflictProgram(action, args, paramTypes)
		if err != nil || len(prog) == 0 {
			b.Fatal(len(prog), err)
		}
	}
}

func BenchmarkSota8ReplicatedReadReuseStats(b *testing.B) {
	a := &ReplicatedApply{}
	_ = a.replicatedReadReuseCache()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = a.replicatedReadReuseStats()
		}
	})
}
