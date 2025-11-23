package core

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"gfs/p2p"
	"io"
	"log"
	"math/rand"
	"slices"
	"sync"
	"time"
)

type FileServer struct {
	FileServerOpts
	peerLock sync.Mutex
	peers    map[string]p2p.Peer
	store    *Store
	quitch   chan struct{}

	metadata   *MetadataStore
	chunkPeers map[string][]string

	peerEncoders  map[string]*gob.Encoder
	chunkServers  map[string]p2p.Peer
	pendingChunks sync.Map

	chunkServerList []string
	rrIndex         int
}

func NewFileServer(opts FileServerOpts) *FileServer {
	storeOpts := StoreOpts{
		Root:              opts.StorageRoot,
		PathTransformFunc: opts.PathTransformFunc,
	}

	if len(opts.ID) == 0 {
		opts.ID = generateID()
	}

	fs := &FileServer{
		FileServerOpts:  opts,
		store:           NewStore(storeOpts),
		quitch:          make(chan struct{}),
		peers:           make(map[string]p2p.Peer),
		metadata:        NewMetadataStore(),
		chunkPeers:      make(map[string][]string),
		peerEncoders:    make(map[string]*gob.Encoder),
		chunkServers:    make(map[string]p2p.Peer),
		pendingChunks:   sync.Map{},
		chunkServerList: make([]string, 0),
	}

	return fs
}

func (s *FileServer) Get(chunkHandle string) (int64, io.ReadCloser, error) {
	if !s.IsMaster {
		return 0, nil, fmt.Errorf("Get só é chamado no Master")
	}

	s.peerLock.Lock()
	servers, ok := s.chunkPeers[chunkHandle]
	s.peerLock.Unlock()

	if !ok || len(servers) == 0 {
		return 0, nil, fmt.Errorf("chunk %s não encontrado", chunkHandle)
	}

	var peer p2p.Peer
	var addr string
	found := false

	for _, idx := range rand.Perm(len(servers)) {
		candidateAddr := servers[idx]

		s.peerLock.Lock()
		p, connected := s.peers[candidateAddr]
		s.peerLock.Unlock()

		if connected {
			peer = p
			addr = candidateAddr
			found = true
			break
		}
	}

	if !found {
		return 0, nil, fmt.Errorf("nenhum dos %d servidores com o chunk %s está conectado", len(servers), chunkHandle)
	}

	chunkChan := make(chan []byte, 1)
	s.pendingChunks.Store(chunkHandle, chunkChan)

	msg := &Message{
		Type:    MessageTypeGetFile,
		Payload: MessageGetFile{ID: s.ID, Key: chunkHandle},
	}

	if err := s.sendMessage(peer, msg); err != nil {
		s.pendingChunks.Delete(chunkHandle)
		return 0, nil, fmt.Errorf("falha ao pedir chunk %s ao chunkserver %s: %w", chunkHandle, addr, err)
	}

	var data []byte
	select {
	case data = <-chunkChan:
		log.Printf("[MASTER] Recebido chunk %s (%d bytes) de %s", chunkHandle, len(data), addr)
	case <-time.After(10 * time.Second):
		s.pendingChunks.Delete(chunkHandle)
		return 0, nil, fmt.Errorf("timeout esperando chunk %s do chunkserver %s", chunkHandle, addr)
	}

	s.pendingChunks.Delete(chunkHandle)

	return int64(len(data)), io.NopCloser(bytes.NewReader(data)), nil
}

func (s *FileServer) Store(filePath string, chunkIndex int, chunkHandle string, r io.Reader) error {
	if !s.IsMaster {
		return fmt.Errorf("Store só é chamado no Master")
	}

	fileBuffer := new(bytes.Buffer)

	tee := io.TeeReader(r, fileBuffer)

	size, err := s.store.Write(chunkHandle, tee)
	if err != nil {
		return err
	}

	targetServers := s.selectChunkServers(3)

	if len(targetServers) == 0 {
		return fmt.Errorf("nenhum chunk server disponível para replicação")
	}

	fmt.Printf("[MASTER] Replicando chunk %s para %d servidores: %v\n", chunkHandle, len(targetServers), targetServers)

	for _, addr := range targetServers {

		s.peerLock.Lock()
		peer, ok := s.peers[addr]
		s.peerLock.Unlock()

		if !ok {
			log.Printf("[AVISO] Servidor %s desconectou antes do envio. Réplica perdida.", addr)
			continue
		}

		s.updateMetadata(filePath, chunkIndex, chunkHandle, addr)

		msg := Message{
			Payload: MessageStoreFile{
				ID:   s.ID,
				Key:  chunkHandle,
				Size: size + 16, // +16 bytes overhead de criptografia (estimado)
			},
		}

		coreMsgBuf := new(bytes.Buffer)
		if err := gob.NewEncoder(coreMsgBuf).Encode(msg); err != nil {
			log.Printf("Erro encoding msg: %v", err)
			continue
		}

		rpc := p2p.RPC{
			Payload: coreMsgBuf.Bytes(),
			Stream:  true,
		}

		s.peerLock.Lock()
		enc, ok := s.peerEncoders[addr]
		s.peerLock.Unlock()

		if !ok {
			continue
		}

		if err := enc.Encode(rpc); err != nil {
			log.Printf("Erro enviando RPC para %s: %v", addr, err)
			continue
		}

		payloadReader := bytes.NewReader(fileBuffer.Bytes())

		n, err := copyEncrypt(s.EncKey, payloadReader, peer)
		if err != nil {
			log.Printf("Erro enviando dados para %s: %v", addr, err)
			continue
		}

		log.Printf("[MASTER] Réplica enviada com sucesso: %s -> %s (%d bytes)", chunkHandle, addr, n)
	}

	return nil
}

func (s *FileServer) selectChunkServers(numReplicas int) []string {
	s.peerLock.Lock()
	defer s.peerLock.Unlock()

	totalServers := len(s.chunkServerList)
	if totalServers == 0 {
		return []string{}
	}

	if totalServers <= numReplicas {
		allServers := make([]string, totalServers)
		copy(allServers, s.chunkServerList)
		return allServers
	}

	selected := make([]string, 0, numReplicas)
	for i := range numReplicas {
		idx := (s.rrIndex + i) % totalServers
		addr := s.chunkServerList[idx]
		selected = append(selected, addr)
	}

	s.rrIndex = (s.rrIndex + 1) % totalServers

	return selected
}

func (s *FileServer) updateMetadata(filePath string, index int, handle, server string) {
	if s.metadata.Files[filePath] == nil {
		s.metadata.Files[filePath] = &FileMetadata{
			Path:   filePath,
			Chunks: make(map[int]ChunkMetadata),
		}
	}
	s.metadata.Files[filePath].Chunks[index] = ChunkMetadata{
		ChunkHandle: handle,
		Servers:     append(s.metadata.Files[filePath].Chunks[index].Servers, server),
	}
	s.chunkPeers[handle] = append(s.chunkPeers[handle], server)
}

func (s *FileServer) OnPeer(p p2p.Peer) error {
	s.peerLock.Lock()
	defer s.peerLock.Unlock()

	addr := p.RemoteAddr().String()
	s.peers[addr] = p

	s.peerEncoders[addr] = gob.NewEncoder(p)

	log.Printf("[NODE %s] Peer conectado: %s", s.ID, addr)

	if !s.IsMaster {
		msg := Message{
			Payload: RegisterChunkServer{Addr: s.ID},
		}
		return s.sendMessage(p, &msg)
	}

	return nil
}

func (s *FileServer) OnPeerDisconnect(p p2p.Peer) error {
	s.peerLock.Lock()
	defer s.peerLock.Unlock()

	addr := p.RemoteAddr().String()
	delete(s.peers, addr)
	delete(s.peerEncoders, addr)
	delete(s.chunkServers, addr)

	newList := make([]string, 0, len(s.chunkServerList))
	for _, existingAddr := range s.chunkServerList {
		if existingAddr != addr {
			newList = append(newList, existingAddr)
		}
	}
	s.chunkServerList = newList

	log.Printf("[NODE %s] Peer desconectado: %s", s.ID, addr)
	return nil
}

func (s *FileServer) loop() {
	defer func() {
		log.Println("file server stopped")
		s.Transport.Close()
	}()

	for {
		select {
		case rpc := <-s.Transport.Consume():
			var msg Message
			if err := gob.NewDecoder(bytes.NewReader(rpc.Payload)).Decode(&msg); err != nil {
				log.Println("decoding error: ", err)
				continue
			}
			if err := s.handleMessage(rpc.From, &msg); err != nil {
				log.Println("handle message error: ", err)
			}
		case <-s.quitch:
			return
		}
	}
}

func (s *FileServer) handleMessage(from string, msg *Message) error {

	s.peerLock.Lock()
	_, ok := s.peers[from]
	s.peerLock.Unlock()

	if !ok {
		log.Printf("Ignorando mensagem do peer desconectado: %s", from)
		return nil
	}

	switch v := msg.Payload.(type) {
	case RegisterChunkServer:
		if s.IsMaster {
			log.Printf("[MASTER] ChunkServer registrado: %s", v.Addr)
			s.peerLock.Lock()

			exists := slices.Contains(s.chunkServerList, from)

			if peer, ok := s.peers[from]; ok {
				s.chunkServers[from] = peer

				if !exists {
					s.chunkServerList = append(s.chunkServerList, from)
					log.Printf("[MASTER] Adicionado à lista de rotação: %s (Total: %d)", from, len(s.chunkServerList))
				}
			}
			s.peerLock.Unlock()
		}
	case StoreChunk:
		if !s.IsMaster {
			return fmt.Errorf("erro: apenas o master pode receber StoreChunk")
		}
		log.Printf("[MASTER] Recebendo chunk %s (idx: %d) de %s", v.ChunkHandle, v.ChunkIndex, from)
		chunkDataReader := bytes.NewReader(v.Data)
		return s.Store(v.FilePath, v.ChunkIndex, v.ChunkHandle, chunkDataReader)

	case UploadComplete:
		log.Printf("[MASTER] Recebido UploadComplete para %s de %s", v.FilePath, from)

		s.peerLock.Lock()
		peer, ok := s.peers[from]
		s.peerLock.Unlock()

		if !ok {
			return fmt.Errorf("peer %s desconectou antes do ACK para %s", from, v.FilePath)
		}

		ackMsg := &Message{
			Type:    MessageTypeAck,
			Payload: Ack{ForFile: v.FilePath, Message: "Upload received"},
		}
		log.Printf("[MASTER] Enviando ACK para %s por %s", from, v.FilePath)
		return s.sendMessage(peer, ackMsg)

	case GetFileMetadataRequest:
		log.Printf("[MASTER] Recebido GetFileMetadataRequest para %s", v.FilePath)

		s.peerLock.Lock()
		meta, ok := s.metadata.Files[v.FilePath]
		s.peerLock.Unlock()

		if !ok {
			return fmt.Errorf("arquivo %s não encontrado nos metadados", v.FilePath)
		}

		handles := make([]string, len(meta.Chunks))
		for i := 0; i < len(meta.Chunks); i++ {
			handles[i] = meta.Chunks[i].ChunkHandle
		}

		s.peerLock.Lock()
		peer := s.peers[from]
		s.peerLock.Unlock()

		resp := &Message{
			Type: MessageTypeGetFileMetadata,
			Payload: GetFileMetadataResponse{
				FilePath:     v.FilePath,
				ChunkHandles: handles,
			},
		}
		return s.sendMessage(peer, resp)

	case GetChunkRequest:
		log.Printf("[MASTER] Recebido GetChunkRequest para %s de %s", v.ChunkHandle, from)

		go func(handle string, clientAddr string) {

			fileSize, r, err := s.Get(handle)
			if err != nil {
				log.Printf("ERRO (goroutine): falha ao buscar chunk %s: %v", handle, err)
				return
			}

			data := make([]byte, fileSize)
			if _, err := io.ReadFull(r, data); err != nil {
				r.Close()
				log.Printf("ERRO (goroutine): falha ao ler chunk local %s: %v", handle, err)
				return
			}
			r.Close()

			s.peerLock.Lock()
			peer, ok := s.peers[clientAddr]
			s.peerLock.Unlock()

			if !ok {
				log.Printf("ERRO (goroutine): peer %s (cliente) não encontrado para responder GetChunk", clientAddr)
				return
			}

			resp := &Message{
				Type: MessageTypeGetChunk,
				Payload: GetChunkResponse{
					ChunkHandle: handle,
					Data:        data,
				},
			}

			log.Printf("[MASTER] Enviando GetChunkResponse (%s) para %s", handle, clientAddr)
			if err := s.sendMessage(peer, resp); err != nil {
				log.Printf("ERRO (goroutine): falha ao enviar resposta GetChunk %s para %s: %v", handle, clientAddr, err)
			}

		}(v.ChunkHandle, from)

		return nil

	case MessageStoreFile:
		return s.handleMessageStoreFile(from, v)
	case MessageGetFile:
		return s.handleMessageGetFile(from, v)
	case GetChunkResponse:
		log.Printf("[MASTER] Recebida resposta GetChunkResponse para %s", v.ChunkHandle)

		val, ok := s.pendingChunks.Load(v.ChunkHandle)
		if !ok {
			log.Printf("[MASTER] Recebido chunk %s inesperado de %s", v.ChunkHandle, from)
			return nil
		}

		chunkChan := val.(chan []byte)
		chunkChan <- v.Data
	}
	return nil
}

func (s *FileServer) handleMessageGetFile(from string, msg MessageGetFile) error {
	if s.IsMaster {
		return fmt.Errorf("master não armazena chunks")
	}
	if !s.store.Has(msg.Key) {
		return fmt.Errorf("chunk %s não existe localmente", msg.Key)
	}

	fileSize, r, err := s.store.Read(msg.Key)
	if err != nil {
		return err
	}
	defer r.Close()

	data := make([]byte, fileSize)
	if _, err := io.ReadFull(r, data); err != nil {
		return fmt.Errorf("falha ao ler chunk local %s: %w", msg.Key, err)
	}

	peer, ok := s.peers[from]
	if !ok {
		return fmt.Errorf("peer %s (Master) não encontrado", from)
	}

	resp := &Message{
		Type: MessageTypeGetChunk,
		Payload: GetChunkResponse{
			ChunkHandle: msg.Key,
			Data:        data,
		},
	}

	fmt.Printf("[CHUNKSERVER %s] Enviando %d bytes para %s\n", s.ID, fileSize, from)
	return s.sendMessage(peer, resp)
}

func (s *FileServer) handleMessageStoreFile(from string, msg MessageStoreFile) error {
	if s.IsMaster {
		return nil
	}

	peer, ok := s.peers[from]
	if !ok {
		return fmt.Errorf("peer %s não encontrado", from)
	}

	n, err := s.store.WriteDecrypt(s.EncKey, msg.Key, io.LimitReader(peer, msg.Size))
	if err != nil {
		return err
	}
	fmt.Printf("[CHUNKSERVER %s] Recebido %d bytes de %s\n", s.ID, n, from)
	peer.CloseStream()
	return nil
}

func (s *FileServer) BootstrapNetwork() error {
	for _, addr := range s.BootstrapNodes {
		if addr == "" {
			continue
		}
		go func(addr string) {
			if err := s.Transport.Dial(addr); err != nil {
				log.Println("dial error: ", err)
			}
		}(addr)
	}
	return nil
}

func (s *FileServer) Start() error {
	fmt.Printf("[%s] starting fileserver...\n", s.Transport.Addr())
	if err := s.Transport.ListenAndAccept(); err != nil {
		return err
	}
	s.loop()
	return nil
}

func (s *FileServer) sendMessage(peer p2p.Peer, msg *Message) error {
	coreMsgBuf := new(bytes.Buffer)
	if err := gob.NewEncoder(coreMsgBuf).Encode(msg); err != nil {
		return fmt.Errorf("falha ao encodar a core message: %w", err)
	}

	rpc := p2p.RPC{
		Payload: coreMsgBuf.Bytes(),
		Stream:  false,
	}

	addr := peer.RemoteAddr().String()
	enc, ok := s.peerEncoders[addr]
	if !ok {
		return fmt.Errorf("encoder para peer %s não encontrado em sendMessage", addr)
	}
	if err := enc.Encode(rpc); err != nil {
		return fmt.Errorf("falha ao enviar RPC para o peer: %w", err)
	}

	return nil
}

func init() {
	gob.Register(MessageStoreFile{})
	gob.Register(MessageGetFile{})
	gob.Register(RegisterChunkServer{})
	gob.Register(StoreChunk{})
	gob.Register(UploadComplete{})
	gob.Register(Ack{})
	gob.Register(GetFileMetadataRequest{})
	gob.Register(GetFileMetadataResponse{})
	gob.Register(GetChunkRequest{})
	gob.Register(GetChunkResponse{})
}
