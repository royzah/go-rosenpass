// SPDX-FileCopyrightText: 2025 Steffen Vogel <post@steffenvogel.de>
// SPDX-License-Identifier: Apache-2.0

package rosenpass

import (
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestPeerGeneration(t *testing.T) {
	p := &peer{}

	if g1, g2 := p.nextGen(), p.nextGen(); g2 <= g1 {
		t.Fatalf("nextGen not monotonic: %d, %d", g1, g2)
	}

	p.markLive(5)
	if !p.superseded(5) || !p.superseded(4) {
		t.Fatal("a generation <= liveGen must be superseded")
	}
	if p.superseded(6) {
		t.Fatal("a newer generation must not be superseded")
	}

	p.markLive(3) // Stale, must not rewind.
	if p.superseded(6) {
		t.Fatal("markLive rewound liveGen")
	}
}

type fakeExpiry struct{ fired chan struct{} }

func (f *fakeExpiry) HandshakeExpired(pid) { f.fired <- struct{}{} }

// Expiry must erase only while the handshake is still live.
func TestExpireHandshakeSuperseded(t *testing.T) {
	newFixture := func() (*Server, *fakeExpiry, *initiatorHandshake) {
		fe := &fakeExpiry{fired: make(chan struct{}, 1)}
		s := &Server{
			peers:      map[pid]*peer{},
			handshakes: map[sid]*initiatorHandshake{},
			handlers:   []Handler{fe},
			logger:     discardLogger(),
		}
		p := &peer{server: s, spkt: spk{0x01}, logger: discardLogger()}
		hs := &initiatorHandshake{handshake: handshake{peer: p, server: s, gen: p.nextGen()}}
		s.handshakes[hs.sidi] = hs
		return s, fe, hs
	}

	s, fe, hs := newFixture()
	s.expireHandshake(hs)
	select {
	case <-fe.fired:
	case <-time.After(time.Second):
		t.Fatal("expected HandshakeExpired for the live handshake")
	}

	s, fe, hs = newFixture()
	hs.peer.markLive(hs.gen + 1) // Newer handshake installed a key.
	s.expireHandshake(hs)
	select {
	case <-fe.fired:
		t.Fatal("HandshakeExpired fired for a superseded handshake")
	case <-time.After(200 * time.Millisecond):
	}
}

// Exercises the peers-map lock under -race; nil endpoints skip the handshake.
func TestPeersConcurrentAccess(t *testing.T) {
	s := &Server{
		peers:      map[pid]*peer{},
		handshakes: map[sid]*initiatorHandshake{},
		logger:     discardLogger(),
	}

	cfgs := make([]PeerConfig, 4)
	for i := range cfgs {
		cfgs[i] = PeerConfig{PublicKey: spk{byte(i + 1)}} // Endpoint nil: no handshake
	}

	var wg sync.WaitGroup

	for _, cfg := range cfgs {
		wg.Add(1)
		go func(cfg PeerConfig) {
			defer wg.Done()
			id := cfg.PID()
			for i := 0; i < 200; i++ {
				if _, err := s.AddPeer(cfg); err != nil {
					t.Errorf("AddPeer: %v", err)
					return
				}
				s.getPeer(id)
				if err := s.RemovePeer(id); err != nil {
					t.Errorf("RemovePeer: %v", err)
					return
				}
			}
		}(cfg)
	}

	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				for _, cfg := range cfgs {
					s.getPeer(cfg.PID())
				}
			}
		}()
	}

	wg.Wait()
}
