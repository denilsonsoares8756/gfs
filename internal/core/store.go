package core

import (
	"errors"
	"fmt"
	"io"
	"log"
	"os"
)

const defaultRootFolderName = "ggnetwork"

type StoreOpts struct {
	Root              string
	PathTransformFunc PathTransformFunc
}

type Store struct {
	StoreOpts
}

func NewStore(opts StoreOpts) *Store {
	if opts.PathTransformFunc == nil {
		opts.PathTransformFunc = DefaultPathTransformFunc
	}
	if len(opts.Root) == 0 {
		opts.Root = defaultRootFolderName
	}
	return &Store{StoreOpts: opts}
}

func (s *Store) Has(chunkHandle string) bool {
	pathKey := s.PathTransformFunc(chunkHandle)
	fullPath := fmt.Sprintf("%s/%s", s.Root, pathKey.FullPath())
	_, err := os.Stat(fullPath)
	return !errors.Is(err, os.ErrNotExist)
}

func (s *Store) Clear() error {
	return os.RemoveAll(s.Root)
}

func (s *Store) Delete(chunkHandle string) error {
	pathKey := s.PathTransformFunc(chunkHandle)
	defer log.Printf("deleted [%s] from disk", pathKey.Filename)

	firstPath := fmt.Sprintf("%s/%s", s.Root, pathKey.FirstPathName())
	return os.RemoveAll(firstPath)
}

func (s *Store) Write(chunkHandle string, r io.Reader) (int64, error) {
	return s.writeStream(chunkHandle, r)
}

func (s *Store) WriteDecrypt(encKey []byte, chunkHandle string, r io.Reader) (int64, error) {
	f, err := s.openFileForWriting(chunkHandle)
	if err != nil {
		return 0, err
	}
	n, err := copyDecrypt(encKey, r, f)
	return int64(n), err
}

func (s *Store) openFileForWriting(chunkHandle string) (*os.File, error) {
	pathKey := s.PathTransformFunc(chunkHandle)
	pathName := fmt.Sprintf("%s/%s", s.Root, pathKey.PathName)

	if err := os.MkdirAll(pathName, os.ModePerm); err != nil {
		return nil, err
	}

	fullPath := fmt.Sprintf("%s/%s", s.Root, pathKey.FullPath())
	return os.Create(fullPath)
}

func (s *Store) writeStream(chunkHandle string, r io.Reader) (int64, error) {
	f, err := s.openFileForWriting(chunkHandle)
	if err != nil {
		return 0, err
	}
	return io.Copy(f, r)
}

func (s *Store) Read(chunkHandle string) (int64, io.ReadCloser, error) {
	return s.readStream(chunkHandle)
}

func (s *Store) readStream(chunkHandle string) (int64, io.ReadCloser, error) {
	pathKey := s.PathTransformFunc(chunkHandle)
	fullPath := fmt.Sprintf("%s/%s", s.Root, pathKey.FullPath())

	file, err := os.Open(fullPath)
	if err != nil {
		return 0, nil, err
	}

	fi, err := file.Stat()
	if err != nil {
		file.Close()
		return 0, nil, err
	}

	return fi.Size(), file, nil
}
