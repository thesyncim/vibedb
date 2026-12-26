package storeio

import "bytes"

// findSteps is how many leaves Find passes before it looks a key up from the
// root.
const findSteps = 2

// Find moves to the row with key, which is no less than the key of the call
// before, and appends its document to dst. overflow names the document instead
// when the leaf doesn't hold it. again asks for a new cursor that begins at key.
func (c *PrimaryGraphCursor) Find(dst, key []byte) (document []byte, overflow PageRef, found, again bool, err error) {
	for step := 0; ; step++ {
		if c.done {
			return dst, PageRef{}, false, false, nil
		}
		rows := c.leaf.Len()
		if at, ok := c.leaf.FindKey(key); ok {
			if ref, out := c.leaf.OverflowRef(at); out {
				return dst, ref, true, false, nil
			}
			if document, ok = c.leaf.AppendValue(dst, at); !ok {
				return dst, PageRef{}, false, false, ErrCommonPrimaryLeafCorrupt
			}
			return document, PageRef{}, true, false, nil
		}
		if rows != 0 {
			var ok bool
			if c.spliceScratch, ok = c.leaf.AppendKey(c.spliceScratch[:0], rows-1); !ok {
				return dst, PageRef{}, false, false, ErrCommonPrimaryLeafCorrupt
			}
			if bytes.Compare(key, c.spliceScratch) < 0 {
				return dst, PageRef{}, false, false, nil
			}
		}
		if step == findSteps {
			return dst, PageRef{}, false, true, nil
		}
		if err := c.advanceLeaf(); err != nil {
			return dst, PageRef{}, false, false, err
		}
	}
}
