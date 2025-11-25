package main

import (
	"gfs/internal/core"
	"gfs/p2p"
	"log"
	"os"
	"strconv"
	"time"
)

func main() {
	port, _ := strconv.Atoi(os.Args[1])
	listenAddr := ":" + strconv.Itoa(port)
	masterAddr := os.Args[2]

	opts := core.FileServerOpts{
		ID:                listenAddr,
		IsMaster:          false,
		StorageRoot:       listenAddr + "_chunks",
		PathTransformFunc: core.CASPathTransformFunc,
		EncKey:            core.NewEncryptionKey(),
		Transport: p2p.NewTCPTransport(p2p.TCPTransportOpts{
			ListenAddr:    listenAddr,
			HandshakeFunc: p2p.GFSHandshakeFunc,
		}),
		BootstrapNodes: []string{masterAddr},
	}

	server := core.NewFileServer(opts)
	server.Transport.(*p2p.TCPTransport).OnPeer = server.OnPeer
	server.Transport.(*p2p.TCPTransport).OnPeerDisconnect = server.OnPeerDisconnect

	time.Sleep(1 * time.Second)
	server.BootstrapNetwork()

	log.Printf("[CHUNKSERVER] Iniciando em %s → Master: %s", listenAddr, masterAddr)
	if err := server.Start(); err != nil {
		log.Fatal(err)
	}

	select {}
}
