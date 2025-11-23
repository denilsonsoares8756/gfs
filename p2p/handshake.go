package p2p

import (
	"bytes"
	"fmt"
	"io"
	"time"
)

type HandshakeFunc func(Peer) error

func NOPHandshakeFunc(Peer) error { return nil }

var MagicHeader = []byte("GFS01")

func GFSHandshakeFunc(p Peer) error {
	if err := p.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return fmt.Errorf("falha ao definir deadline do handshake: %w", err)
	}

	if _, err := p.Write(MagicHeader); err != nil {
		return fmt.Errorf("falha ao enviar magic header: %w", err)
	}

	remoteHeader := make([]byte, len(MagicHeader))
	if _, err := io.ReadFull(p, remoteHeader); err != nil {
		return fmt.Errorf("falha ao ler magic header remoto: %w", err)
	}

	if !bytes.Equal(MagicHeader, remoteHeader) {
		return fmt.Errorf("handshake inválido: header esperado %s, recebido %s", MagicHeader, remoteHeader)
	}

	if err := p.SetDeadline(time.Time{}); err != nil {
		return fmt.Errorf("falha ao resetar deadline: %w", err)
	}

	fmt.Printf("[%s] Handshake GFS bem-sucedido\n", p.RemoteAddr())
	return nil
}
