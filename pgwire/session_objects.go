package pgwire

import (
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibejson/x/byteview"
)

// protocolObjects holds the single replaceable unnamed object and the named
// objects of one protocol kind. The named table owns its keys and is allocated
// only on the first named Parse or Bind.
type protocolObjects[T any] struct {
	unnamed *T
	named   *bytemap.Table[*T]
}

func (o *protocolObjects[T]) get(name string) (*T, bool) {
	return o.getBytes(byteview.Bytes(name))
}

func (o *protocolObjects[T]) getBytes(name []byte) (*T, bool) {
	if len(name) == 0 {
		return o.unnamed, o.unnamed != nil
	}
	if o.named == nil {
		return nil, false
	}
	return o.named.Get(name)
}

func (o *protocolObjects[T]) set(name string, v *T) {
	if name == "" {
		o.unnamed = v
		return
	}
	if o.named == nil {
		o.named = bytemap.NewTable[*T](1)
	}
	o.named.PutString(name, v)
}

func (o *protocolObjects[T]) delete(name string) {
	if name == "" {
		o.unnamed = nil
	} else if o.named != nil {
		o.deleteNamed(byteview.Bytes(name))
	}
}

func (o *protocolObjects[T]) deleteNamed(name []byte) {
	// Delete rewinds the arena on the last entry. Inspect its size first
	// so a large name does not pin the peak allocation for the session.
	large := o.named.ArenaBytes() > retainedBuffer
	o.named.Delete(name)
	if large && o.named.Len() == 0 {
		o.named = nil
	}
}

func (o *protocolObjects[T]) resetNamed() {
	if o.named == nil {
		return
	}
	if o.named.ArenaBytes() > retainedBuffer {
		o.named = nil
		return
	}
	o.named.Reset()
}

func (o *protocolObjects[T]) namedLen() int {
	if o.named == nil {
		return 0
	}
	return o.named.Len()
}

// eachNamed lends each key until the end of the iteration. The caller may
// delete the current entry. Inserting or replacing entries is not supported.
func (o *protocolObjects[T]) eachNamed(yield func([]byte, *T) bool) {
	if o.named != nil {
		o.named.Iterate(yield)
	}
}
