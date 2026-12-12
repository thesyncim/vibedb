package gateway

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

func BenchmarkPGWireClusterCopyFrom64Rows(b *testing.B) {
	executor, _ := newSQLRF3TestExecutor(b)
	clock := hlc.NewClock(nil, 0)
	decisions := distributedtxn.NewMemoryDecisionStore()
	participants := distributedtxn.NewMemoryParticipantStore()
	adapter := NewShardParticipantAdapter(participants)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        clock,
		Decisions:    decisions,
		Participants: adapter,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		b.Fatal(err)
	}
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	server, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: executor,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return authority, nil
			},
			DistributedTxn: coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		b.Fatal(err)
	}
	defer server.Close()

	clientConn, serverConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.ServeConn(serverConn)
	}()
	defer func() {
		_ = clientConn.Close()
		<-done
	}()
	reader := bufio.NewReader(clientConn)

	// Startup handshake (protocol 3.0)
	var startupBody []byte
	startupBody = binary.BigEndian.AppendUint32(startupBody, 196608)
	startupBody = append(startupBody, "user\x00alice\x00database\x00app\x00\x00"...)
	startup := make([]byte, 4+len(startupBody))
	binary.BigEndian.PutUint32(startup[:4], uint32(len(startup)))
	copy(startup[4:], startupBody)
	if _, err := clientConn.Write(startup); err != nil {
		b.Fatal(err)
	}
	for {
		tag, _, err := readPGWireFrame(reader)
		if err != nil {
			b.Fatal(err)
		}
		if tag == 'Z' {
			break
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		var data strings.Builder
		for row := 0; row < 64; row++ {
			fmt.Fprintf(&data, "b-%06d-%02d\t%d\n", iter, row, row)
		}
		b.SetBytes(int64(data.Len()))
		payload := make([]byte, 0, data.Len()+128)
		payload = append(payload, typedProtocolFrame('Q', typedProtocolCString(nil, `COPY messages (id, n) FROM STDIN`))...)
		payload = append(payload, typedProtocolFrame('d', []byte(data.String()))...)
		payload = append(payload, typedProtocolFrame('c', nil)...)
		if _, err := clientConn.Write(payload); err != nil {
			b.Fatal(err)
		}
		for {
			tag, body, err := readPGWireFrame(reader)
			if err != nil {
				b.Fatal(err)
			}
			if tag == 'E' {
				b.Fatalf("COPY failed: %q", body)
			}
			if tag == 'Z' {
				break
			}
		}
	}
}

func readPGWireFrame(r *bufio.Reader) (byte, []byte, error) {
	tag, err := r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return 0, nil, err
	}
	n := int(uint32(lenBuf[0])<<24|uint32(lenBuf[1])<<16|uint32(lenBuf[2])<<8|uint32(lenBuf[3])) - 4
	body := make([]byte, n)
	if n > 0 {
		if _, err := io.ReadFull(r, body); err != nil {
			return 0, nil, err
		}
	}
	return tag, body, nil
}
