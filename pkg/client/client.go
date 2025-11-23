package client

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"gfs/internal/core"
	"gfs/p2p"
	"io"
	"log"
	"os"
	"sync"
	"time"
)

const chunkSize = 64 * 1024

type GFSClient struct {
	masterAddr      string
	transport       p2p.Transport
	peer            p2p.Peer
	peerLock        sync.Mutex
	peerChan        chan struct{}
	enc             *gob.Encoder
	pendingAcks     sync.Map
	pendingMetadata sync.Map
	pendingChunks   sync.Map
}

func NewGFSClient(masterAddr string) *GFSClient {
	c := &GFSClient{
		masterAddr:      masterAddr,
		peerChan:        make(chan struct{}, 1),
		pendingMetadata: sync.Map{},
		pendingChunks:   sync.Map{},
	}
	opts := p2p.TCPTransportOpts{
		ListenAddr:    "",
		HandshakeFunc: p2p.GFSHandshakeFunc,
		OnPeer:        c.setPeer,
	}
	c.transport = p2p.NewTCPTransport(opts)
	return c
}

func (c *GFSClient) Connect() {
retry:
	for {
		if err := c.transport.Dial(c.masterAddr); err != nil {
			log.Printf("Conectando ao Master %s... %v", c.masterAddr, err)
			time.Sleep(1 * time.Second)
			continue retry
		}

		select {
		case <-c.peerChan:
			break retry
		case <-time.After(3 * time.Second):
			log.Println("[CLIENTE] Timeout esperando pelo peer, tentando novamente...")
			continue retry
		}
	}

	log.Println("[CLIENTE] Conectado ao Master")
	go c.loop()
}

func (c *GFSClient) setPeer(p p2p.Peer) error {
	c.peerLock.Lock()
	defer c.peerLock.Unlock()

	if c.peer != nil {
		return nil
	}

	c.peer = p
	c.enc = gob.NewEncoder(p)
	log.Println("[CLIENTE] Conexão (peer) com Master estabelecida.")

	select {
	case c.peerChan <- struct{}{}:
	default:
	}
	return nil
}

func (c *GFSClient) Put(localPath, remotePath string) {
	file, err := os.Open(localPath)
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()

	fi, _ := file.Stat()
	totalChunks := (fi.Size() + chunkSize - 1) / chunkSize
	fmt.Printf("Enviando %s (%d bytes, %d chunks)\n", remotePath, fi.Size(), totalChunks)

	ackChan := make(chan struct{})
	c.pendingAcks.Store(remotePath, ackChan)

	chunkIndex := 0
	buf := make([]byte, chunkSize)

	for {
		n, err := file.Read(buf)
		if n == 0 {
			if err == io.EOF {
				break
			}
			log.Fatal(err)
		}

		chunkData := buf[:n]
		chunkHandle := fmt.Sprintf("%s_chunk_%d", remotePath, chunkIndex)

		msg := core.Message{
			Type: core.MessageTypeStoreChunk,
			Payload: core.StoreChunk{
				ChunkHandle: chunkHandle,
				FilePath:    remotePath,
				ChunkIndex:  chunkIndex,
				Data:        chunkData,
			},
		}

		c.sendToMaster(msg)
		chunkIndex++
	}

	completeMsg := core.Message{
		Type: core.MessageTypeUploadComplete,
		Payload: core.UploadComplete{
			FilePath: remotePath,
		},
	}
	log.Println("[CLIENTE] Enviando UploadComplete...")
	c.sendToMaster(completeMsg)

	log.Println("[CLIENTE] Aguardando confirmação do Master...")
	select {
	case <-ackChan:
		fmt.Println("Upload concluído!")
	case <-time.After(10 * time.Second):
		log.Println("[CLIENTE] Erro: Timeout! O Master não confirmou o upload.")
		c.pendingAcks.Delete(remotePath)
	}
}

func (c *GFSClient) Get(remotePath, localPath string) {
	file, err := os.Create(localPath)
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()

	log.Printf("[CLIENTE] Pedindo metadados para %s", remotePath)
	metaChan := make(chan *core.GetFileMetadataResponse, 1)
	c.pendingMetadata.Store(remotePath, metaChan)

	reqMeta := core.Message{
		Type:    core.MessageTypeGetFileMetadata,
		Payload: core.GetFileMetadataRequest{FilePath: remotePath},
	}
	c.sendToMaster(reqMeta)

	var metaResp *core.GetFileMetadataResponse
	select {
	case metaResp = <-metaChan:
		log.Printf("[CLIENTE] Recebidos metadados: %d chunks", len(metaResp.ChunkHandles))
	case <-time.After(10 * time.Second):
		log.Printf("[CLIENTE] Erro: Timeout esperando metadados para %s", remotePath)
		return
	}
	c.pendingMetadata.Delete(remotePath)

	for i, handle := range metaResp.ChunkHandles {
		log.Printf("[CLIENTE] Pedindo chunk %d/%d (%s)", i+1, len(metaResp.ChunkHandles), handle)

		chunkChan := make(chan []byte, 1)
		c.pendingChunks.Store(handle, chunkChan)

		reqChunk := core.Message{
			Type:    core.MessageTypeGetChunk,
			Payload: core.GetChunkRequest{ChunkHandle: handle},
		}
		c.sendToMaster(reqChunk)

		var data []byte
		select {
		case data = <-chunkChan:
			if _, err := file.Write(data); err != nil {
				log.Fatalf("[CLIENTE] Erro ao escrever chunk %s no arquivo: %v", handle, err)
			}
		case <-time.After(10 * time.Second):
			log.Printf("[CLIENTE] Erro: Timeout esperando pelo chunk %s", handle)
			c.pendingChunks.Delete(handle)
			return
		}
		c.pendingChunks.Delete(handle)
	}

	fmt.Println("Download concluído!")
}

func (c *GFSClient) sendToMaster(msg core.Message) {
	c.peerLock.Lock()
	enc := c.enc
	c.peerLock.Unlock()

	if enc == nil {
		log.Fatal("[CLIENTE] Erro crítico: tentando enviar sem encoder.")
	}

	coreMsgBuf := new(bytes.Buffer)
	if err := gob.NewEncoder(coreMsgBuf).Encode(msg); err != nil {
		log.Printf("[CLIENTE] Erro ao encodar msg interna: %v", err)
		return
	}

	rpc := p2p.RPC{
		Payload: coreMsgBuf.Bytes(),
		Stream:  false,
	}

	if err := enc.Encode(rpc); err != nil {
		log.Printf("[CLIENTE] Erro ao enviar RPC: %v", err)
	}
}

func (c *GFSClient) loop() {
	defer func() {
		log.Println("[CLIENTE] Loop de escuta encerrado.")
	}()

	for {
		rpc, ok := <-c.transport.Consume()
		if !ok {
			return
		}

		var msg core.Message
		if err := gob.NewDecoder(bytes.NewReader(rpc.Payload)).Decode(&msg); err != nil {
			log.Printf("[CLIENTE] Erro ao decodificar msg do Master: %v", err)
			continue
		}

		if msg.Type == core.MessageTypeAck {
			payload, ok := msg.Payload.(core.Ack)
			if !ok {
				log.Printf("[CLIENTE] Recebido ACK mal formatado: %+v", msg.Payload)
				continue
			}

			val, ok := c.pendingAcks.Load(payload.ForFile)
			if !ok {
				log.Printf("[CLIENTE] Recebido ACK para arquivo desconhecido: %s", payload.ForFile)
				continue
			}

			ackChan, ok := val.(chan struct{})
			if !ok {
				log.Printf("[CLIENTE] Erro interno: pendingAck não é um canal")
				continue
			}

			log.Printf("[CLIENTE] Recebido ACK para: %s", payload.ForFile)
			close(ackChan)
			c.pendingAcks.Delete(payload.ForFile)
		}

		switch msg.Type {
		case core.MessageTypeGetFileMetadata:
			payload, ok := msg.Payload.(core.GetFileMetadataResponse)
			if !ok {
				log.Printf("[CLIENTE] Recebido GetFileMetadata mal formatado: %+v", msg.Payload)
				continue
			}

			val, ok := c.pendingMetadata.Load(payload.FilePath)
			if !ok {
				log.Printf("[CLIENTE] Recebido metadata para arquivo inesperado: %s", payload.FilePath)
				continue
			}
			metaChan := val.(chan *core.GetFileMetadataResponse)
			metaChan <- &payload

		case core.MessageTypeGetChunk:
			payload, ok := msg.Payload.(core.GetChunkResponse)
			if !ok {
				log.Printf("[CLIENTE] Recebido GetChunk mal formatado: %+v", msg.Payload)
				continue
			}

			val, ok := c.pendingChunks.Load(payload.ChunkHandle)
			if !ok {
				log.Printf("[CLIENTE] Recebido chunk inesperado: %s", payload.ChunkHandle)
				continue
			}
			chunkChan := val.(chan []byte)
			chunkChan <- payload.Data
		}
	}
}
