package core

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"gfs/p2p"
	"strings"
)

type PathKey struct {
	PathName string
	Filename string
}

func (p PathKey) FirstPathName() string {
	paths := strings.Split(p.PathName, "/")
	if len(paths) == 0 {
		return ""
	}
	return paths[0]
}

func (p PathKey) FullPath() string {
	return fmt.Sprintf("%s/%s", p.PathName, p.Filename)
}

type PathTransformFunc func(string) PathKey

var DefaultPathTransformFunc = func(key string) PathKey {
	return PathKey{
		PathName: key,
		Filename: key,
	}
}

var CASPathTransformFunc PathTransformFunc = func(key string) PathKey {
	hash := sha256.Sum256([]byte(key))
	hashStr := hex.EncodeToString(hash[:])

	block := hashStr[:4]
	filename := hashStr[4:]

	return PathKey{
		PathName: block,
		Filename: filename,
	}
}

type FileServerOpts struct {
	ID                string
	EncKey            []byte
	StorageRoot       string
	PathTransformFunc PathTransformFunc
	Transport         p2p.Transport
	BootstrapNodes    []string
	IsMaster          bool
}

type ChunkMetadata struct {
	ChunkHandle string
	Servers     []string
}

type FileMetadata struct {
	Path   string
	Chunks map[int]ChunkMetadata
}

type MetadataStore struct {
	Files map[string]*FileMetadata
}

func NewMetadataStore() *MetadataStore {
	return &MetadataStore{
		Files: make(map[string]*FileMetadata),
	}
}

func NewEncryptionKey() []byte {
	key := sha256.Sum256([]byte("foreverstore-dev-key"))
	return key[:]
}
