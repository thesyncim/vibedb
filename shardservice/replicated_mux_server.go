package shardservice

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func (server *ReplicatedServer) serveReplicatedMuxConn(
	ctx context.Context,
	conn net.Conn,
	reader *bufio.Reader,
	peer rafttransport.NodeID,
	authenticated bool,
	directoryPeer serviceauthz.AuthenticatedPeer,
) error {
	// Clear any per-request deadline inherited from initial frame peek;
	// multiplexed streams enforce server.requestTimeout per-RPC via context.
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return err
	}

	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()

	routes := newServerRouteTable(DefaultReplicatedMuxMaxRouteHandles)
	sem := make(chan struct{}, DefaultReplicatedMuxMaxInFlight)

	var (
		writeMu      sync.Mutex
		writeEnc     FrameEncoder
		writeErrOnce sync.Once
		writeErr     error
		wg           sync.WaitGroup
	)
	recordWriteErr := func(err error) {
		if err == nil {
			return
		}
		writeErrOnce.Do(func() {
			writeErr = err
			cancelConn()
			_ = conn.Close()
		})
	}

	for {
		// Acquire concurrency slot BEFORE reading the next frame so TCP flow
		// control applies natural backpressure when MaxInFlight is reached.
		select {
		case sem <- struct{}{}:
		case <-connCtx.Done():
			wg.Wait()
			if writeErr != nil {
				return writeErr
			}
			return context.Cause(connCtx)
		}

		bufPtr := replicatedReadScratchPool.Get().(*[]byte)
		scratch := (*bufPtr)[:0]
		decoded, body, fromScratch, charged, err := decodeReplicatedMuxRequestInto(
			reader, &server.frames, routes, scratch, true,
		)
		if err != nil {
			<-sem
			releaseMuxReadScratch(bufPtr, body, fromScratch)
			if errors.Is(err, errFrameBudget) {
				server.frameRejected.Add(1)
			}
			if errors.Is(err, io.EOF) {
				// Graceful client EOF: let already-admitted in-flight RPCs
				// finish flushing their responses before closing.
				wg.Wait()
				return writeErr
			}
			cancelConn()
			_ = conn.Close()
			wg.Wait()
			if writeErr != nil {
				return writeErr
			}
			return err
		}

		wg.Add(1)
		go func(
			decoded decodedMuxRequest,
			bufPtr *[]byte,
			body []byte,
			fromScratch bool,
			charged int64,
		) {
			defer wg.Done()
			defer func() { <-sem }()
			defer server.frames.release(charged)
			defer releaseMuxReadScratch(bufPtr, body, fromScratch)

			if decoded.unknownHandle {
				writeMu.Lock()
				wErr := writeEnc.EncodeReplicatedMuxResponse(
					conn, decoded.streamID, muxStatusUnknownRouteHandle, 0, nil,
				)
				writeMu.Unlock()
				if wErr != nil {
					recordWriteErr(wErr)
				}
				return
			}

			requestCtx, cancelReq := context.WithTimeout(connCtx, server.requestTimeout)
			defer cancelReq()

			request := decoded.request
			if authenticated {
				directory := server.directory.Load()
				if server.serviceDirectoryRequired.Load() && directory == nil {
					writeMu.Lock()
					wErr := writeEnc.EncodeReplicatedMuxResponse(
						conn, decoded.streamID, muxStatusOK, 0,
						&ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable},
					)
					writeMu.Unlock()
					if wErr != nil {
						recordWriteErr(wErr)
					}
					return
				}
				authorized := false
				if directory != nil {
					authorized = server.authorizeReplicatedPeerWithDirectoryRefresh(requestCtx, directoryPeer, request)
				} else {
					authorized = server.authorizeReplicated(peer, request)
				}
				if !authorized {
					var flags uint8
					if decoded.routeHandle != 0 {
						routes.evict(decoded.routeHandle)
						flags |= muxFlagRouteEvicted
					}
					writeMu.Lock()
					wErr := writeEnc.EncodeReplicatedMuxResponse(
						conn, decoded.streamID, muxStatusOK, flags,
						&ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnauthorized},
					)
					writeMu.Unlock()
					if wErr != nil {
						recordWriteErr(wErr)
					}
					return
				}
			}

			response := server.executeReplicatedAuthenticated(requestCtx, request, authenticated)
			if response.readLease != nil {
				defer response.readLease.Release()
			}

			var flags uint8
			useCompactResp := false
			if decoded.routeHandle != 0 {
				if response.HasState && response.State.Fence == request.Fence {
					useCompactResp = canEncodeReplicatedMuxCompactResponse(response, request.Fence)
				} else if response.HasState && response.State.Fence != request.Fence {
					// Serving fence changed (e.g. term/epoch/split): evict stale handle.
					routes.evict(decoded.routeHandle)
					flags |= muxFlagRouteEvicted
				}
			} else if decoded.registerHandle != 0 && canUseReplicatedRouteHandle(request) &&
				response.HasState && response.State.Fence == request.Fence {
				if routes.register(decoded.registerHandle, routeKeyFromRequest(request)) {
					flags |= muxFlagRouteRegistered
					useCompactResp = canEncodeReplicatedMuxCompactResponse(response, request.Fence)
				}
			}

			writeMu.Lock()
			var wErr error
			if useCompactResp {
				wErr = writeEnc.EncodeReplicatedMuxCompactResponse(
					conn, decoded.streamID, flags, request.Fence, response,
				)
			} else {
				wErr = writeEnc.EncodeReplicatedMuxResponse(
					conn, decoded.streamID, muxStatusOK, flags, response,
				)
			}
			writeMu.Unlock()
			if wErr != nil {
				recordWriteErr(wErr)
			}
		}(decoded, bufPtr, body, fromScratch, charged)
	}
}

func releaseMuxReadScratch(bufPtr *[]byte, body []byte, fromScratch bool) {
	if fromScratch {
		clear(body)
		replicatedReadScratchPool.Put(bufPtr)
		return
	}
	if len(body) > 0 && cap(body) <= replicatedReadScratchMaxPoolCap {
		clear(body)
		*bufPtr = body[:0]
		replicatedReadScratchPool.Put(bufPtr)
		return
	}
	if orig := *bufPtr; cap(orig) > 0 && cap(orig) <= replicatedReadScratchMaxPoolCap {
		clear(orig[:cap(orig)])
		*bufPtr = orig[:0]
		replicatedReadScratchPool.Put(bufPtr)
	}
}
