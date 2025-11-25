package main

import (
	"gfs/pkg/client"
	"log"
	"os"
)

func main() {
	action := os.Args[1]
	masterAddr := ":3000"

	cli := client.NewGFSClient(masterAddr)

	cli.Connect()

	switch action {
	case "put":
		localPath := os.Args[2]
		remotePath := os.Args[3]
		cli.Put(localPath, remotePath)
	case "get":
		remotePath := os.Args[2]
		localPath := os.Args[3]
		cli.Get(remotePath, localPath)
	default:
		log.Fatal("Ação inválida: put ou get")
	}
}
