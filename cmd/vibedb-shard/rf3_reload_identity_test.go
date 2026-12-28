package main

import (
	"reflect"
	"testing"
)

// Exercise each persisted field independently so adding a manifest field
// without updating the reload checks fails closed in the test suite.
func TestRF3ReloadChecksPersistedFields(t *testing.T) {
	var group, changedGroup rf3ManifestGroup
	testRF3ReloadFields(t, reflect.ValueOf(&changedGroup).Elem(), "group", func() bool {
		return group.equal(changedGroup)
	})
	var gateway, changedGateway rf3ManifestGateway
	testRF3ReloadFields(t, reflect.ValueOf(&changedGateway).Elem(), "gateway", func() bool {
		return gateway.samePersistedConfig(&changedGateway)
	})
}

func testRF3ReloadFields(t *testing.T, value reflect.Value, name string, equal func() bool) {
	t.Helper()
	switch value.Kind() {
	case reflect.Struct:
		for i := range value.NumField() {
			field := value.Type().Field(i)
			if field.IsExported() && field.Tag.Get("json") != "-" {
				testRF3ReloadFields(t, value.Field(i), name+"."+field.Name, equal)
			}
		}
		return
	case reflect.Array:
		testRF3ReloadFields(t, value.Index(0), name+"[0]", equal)
		return
	case reflect.Slice:
		value.Set(reflect.MakeSlice(value.Type(), 0, 0))
	case reflect.Pointer:
		value.Set(reflect.New(value.Type().Elem()))
	case reflect.String:
		value.SetString("changed")
	case reflect.Bool:
		value.SetBool(true)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		value.SetUint(1)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		value.SetInt(1)
	default:
		t.Fatalf("unhandled persisted field %s of type %s", name, value.Type())
	}
	if equal() {
		t.Errorf("reload accepted a change to %s", name)
	}
	value.SetZero()
	if !equal() {
		t.Fatalf("identical configuration rejected after restoring %s", name)
	}
}
