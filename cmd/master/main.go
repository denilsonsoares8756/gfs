package main

import (
	"gfs/internal/core"
	"gfs/p2p"
	"log"
)

func main() {
	opts := core.FileServerOpts{
		ID:                "MASTER",
		IsMaster:          true,
		StorageRoot:       "master_storage",
		PathTransformFunc: core.CASPathTransformFunc,
		EncKey:            core.NewEncryptionKey(),
		Transport: p2p.NewTCPTransport(p2p.TCPTransportOpts{
			ListenAddr:    ":3000",
			HandshakeFunc: p2p.GFSHandshakeFunc,
		}),
		BootstrapNodes: []string{},
	}

	server := core.NewFileServer(opts)
	server.Transport.(*p2p.TCPTransport).OnPeer = server.OnPeer
	server.Transport.(*p2p.TCPTransport).OnPeerDisconnect = server.OnPeerDisconnect

	log.Println("[MASTER] Iniciando na porta :3000")
	if err := server.Start(); err != nil {
		log.Fatal(err)
	}

	select {}
}
