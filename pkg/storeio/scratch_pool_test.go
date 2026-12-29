package storeio

import "testing"

func TestRawStreamViewReleasesStructuralTail(t *testing.T) {
	raw := []byte("borrowed")
	var dst RawStreamView
	dst.kind = RawStreamStructural
	dst.st.raw = raw
	dst.st.rawData = raw
	dst.st.fsst.data = raw
	if err := OpenRawColumnStreamInto(&dst, RawStreamFOR, 0, 1, nil); err != ErrRawStreamInvalid {
		t.Fatalf("invalid raw stream: %v", err)
	}
	if dst.kind != RawStreamNone || dst.st.raw != nil || dst.st.rawData != nil || dst.st.fsst.data != nil {
		t.Fatal("invalid reopen retained structural data")
	}
}
