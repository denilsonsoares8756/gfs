package p2p

import (
	"fmt"
	"io"
	"time"
)

type HandshakeFunc func(Peer) error

func NOPHandshakeFunc(Peer) error { return nil }

var MagicHeader = []byte("GFS01")

func GFSHandshakeFunc(p Peer) error {
	p.SetDeadline(time.Now().Add(3 * time.Second))

	p.Write(MagicHeader)

	remoteHeader := make([]byte, len(MagicHeader))
	io.ReadFull(p, remoteHeader)

	p.SetDeadline(time.Time{})

	fmt.Printf("[%s] Handshake GFS bem-sucedido\n", p.RemoteAddr())
	return nil
}
