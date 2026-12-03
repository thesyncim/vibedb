package executionpin

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

// TestBindingCarriesRequestKeyGoldenAndGeometry pins the in-place format: the
// binding starts with the 89 opaque request-key bytes, and every record that
// embeds it grows by exactly the key-minus-digest delta.
func TestBindingCarriesRequestKeyGoldenAndGeometry(t *testing.T) {
	if RequestKeyBytes != 89 || bindingBytes != 281 || CommandBytes != 493 ||
		AcquireCertificateBytes != 425 || RecordBytes != 681 || CompletionBytes != 945 ||
		TerminalCertificateBytes != 288 || LeaseCertificateBytes != 184 {
		t.Fatalf("geometry key=%d binding=%d command=%d acquire=%d record=%d completion=%d",
			RequestKeyBytes, bindingBytes, CommandBytes, AcquireCertificateBytes, RecordBytes, CompletionBytes)
	}
	binding := testBinding()
	encoded := appendBinding(nil, binding)
	if len(encoded) != bindingBytes || !bytes.Equal(encoded[:RequestKeyBytes], binding.RequestKey[:]) ||
		!bytes.Equal(encoded[RequestKeyBytes:RequestKeyBytes+32], binding.RequestDigest[:]) {
		t.Fatalf("binding layout=%x", encoded)
	}
	opened, ok := openBinding(encoded)
	if !ok || opened != binding {
		t.Fatalf("binding round trip=%+v ok=%t", opened, ok)
	}
	bindingDigest, err := BindingDigest(binding)
	if err != nil {
		t.Fatal(err)
	}
	pin, err := DerivePinIDFromBindingDigest(bindingDigest)
	if err != nil {
		t.Fatal(err)
	}
	command, err := AppendCommand(nil, testAcquire())
	if err != nil {
		t.Fatal(err)
	}
	commandDigest := sha256.Sum256(command)
	for _, golden := range []struct {
		name string
		got  []byte
		want string
	}{
		{"binding", sha256Bytes(encoded), "fe269f24a71eac82a61fb2ae0e8d6e037e1e6a4c6786a8221c309b56c1a86b87"},
		{"binding_digest", bindingDigest[:], "84c4cca865b48aef30a0cba91f29bcc1b029926d3ac43392338e6beb6c723ba4"},
		{"pin", pin[:], "57c715e026bd97178b85bf84b9107dd6df53d5d57c0fcdd7b29cc62f8f93bb4f"},
		{"command", commandDigest[:], "f97b3182f99cf0fdac9686e4d592cb81ff1125b2b80114acad66ecfc1b1c5cd2"},
	} {
		if got := hex.EncodeToString(golden.got); got != golden.want {
			t.Errorf("%s=%s want=%s", golden.name, got, golden.want)
		}
	}

	// Truncation and semantic corruption of the record that carries the key.
	record := Apply(Record{}, false, testAcquire(), 10, testClock(10), testDigest(30), testDigest(31)).Record
	raw, err := AppendRecord(nil, record)
	if err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{len(raw) - 1, len(raw) + 1, len(raw) - RequestKeyBytes} {
		resized := make([]byte, size)
		copy(resized, raw)
		if _, err := OpenRecord(resized); err == nil {
			t.Fatalf("record of %d bytes opened", size)
		}
	}
	zeroKey := bytes.Clone(raw)
	clear(zeroKey[48 : 48+RequestKeyBytes])
	sealSHA(zeroKey, recordChecksumDomain)
	if _, err := OpenRecord(zeroKey); err == nil {
		t.Fatal("record with a resealed zero request key opened")
	}
	otherKey := bytes.Clone(raw)
	otherKey[48] ^= 1
	sealSHA(otherKey, recordChecksumDomain)
	if _, err := OpenRecord(otherKey); err == nil {
		t.Fatal("record whose request key no longer derives its PinID opened")
	}
	flipped := bytes.Clone(command)
	flipped[8] ^= 1
	if _, err := OpenCommand(flipped); err == nil {
		t.Fatal("command with a corrupted request key opened")
	}
}

func sha256Bytes(raw []byte) []byte {
	digest := sha256.Sum256(raw)
	return digest[:]
}
