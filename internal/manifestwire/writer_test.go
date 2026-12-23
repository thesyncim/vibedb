package manifestwire

import "testing"

func TestWriterResetZeroAllocs(t *testing.T) {
	w := NewWriter(256)
	items := []string{"alpha", "beta", "gamma"}
	build := func() []byte {
		w.Reset()
		w.Raw("{")
		w.Str(`"name":`, "node-1")
		w.Number(`"gen":`, 42)
		w.Integer(`"delta":`, -7)
		w.Boolean(`"ok":`, true)
		List(&w, `"items":`, items, String)
		w.Raw("}")
		raw, err := w.Bytes()
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	want := `{"name":"node-1","gen":42,"delta":-7,"ok":true,"items":["alpha","beta","gamma"]}`
	if got := string(build()); got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		_ = build()
	}); allocs != 0 {
		t.Fatalf("warm Writer.Reset + encode allocs = %v, want 0", allocs)
	}
}
