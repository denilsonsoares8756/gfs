package core

type MessageType string

const (
	MessageTypeRegisterChunkServer MessageType = "REGISTER_CHUNK_SERVER"
	MessageTypeGetChunkServers     MessageType = "GET_CHUNK_SERVERS"
	MessageTypeStoreChunk          MessageType = "STORE_CHUNK"
	MessageTypeChunkStored         MessageType = "CHUNK_STORED"
	MessageTypeUploadComplete      MessageType = "UPLOAD_COMPLETE"
	MessageTypeAck                 MessageType = "ACK"
	MessageTypeGetFileMetadata     MessageType = "GET_FILE_METADATA"
	MessageTypeGetChunk            MessageType = "GET_CHUNK"
	MessageTypeStoreFile           MessageType = "STORE_FILE"
	MessageTypeGetFile             MessageType = "GET_FILE"
)

type Message struct {
	Type    MessageType
	Payload any
}

type RegisterChunkServer struct {
	Addr string
}

type GetChunkServers struct {
	ChunkHandle string
}

type StoreChunk struct {
	ChunkHandle string
	FilePath    string
	ChunkIndex  int
	Data        []byte
}

type ChunkServersResponse struct {
	Servers []string
}

type UploadComplete struct {
	FilePath string
}

type Ack struct {
	ForFile string
	Message string
}

type MessageStoreFile struct {
	ID   string
	Key  string
	Size int64
}

type MessageGetFile struct {
	ID  string
	Key string
}

// Cliente -> Master
type GetFileMetadataRequest struct {
	FilePath string
}

// Master -> Cliente
type GetFileMetadataResponse struct {
	FilePath     string
	ChunkHandles []string
}

// Cliente -> Master
type GetChunkRequest struct {
	ChunkHandle string
}

// Master -> Cliente
type GetChunkResponse struct {
	ChunkHandle string
	Data        []byte
}
