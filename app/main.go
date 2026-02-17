package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"

	"github.com/codecrafters-io/redis-starter-go/internal/client"
	"github.com/codecrafters-io/redis-starter-go/internal/config"
	"github.com/codecrafters-io/redis-starter-go/internal/replication"
	"github.com/codecrafters-io/redis-starter-go/internal/resp"
	"github.com/codecrafters-io/redis-starter-go/internal/router"
	"github.com/codecrafters-io/redis-starter-go/internal/store"
)

func main() {
	config := config.ParseFlags()

	tcpAddress := fmt.Sprintf("0.0.0.0:%s", config.Port)
	l, err := net.Listen("tcp", tcpAddress)
	if err != nil {
		fmt.Printf("Failed to bind to port %s", config.Port)
		os.Exit(1)
	}
	defer l.Close()
	log.Printf("Redis server listening on port %s\n", config.Port)
	log.Println("Creating data store...")
	store := store.NewStore(config)
	propagator := replication.NewPropagator()
	if err := store.Load(); err != nil {
		log.Fatalf("Failed to load RDB file: %v", err)
	}
	store.StartCleaner(context.Background())
	log.Println("Creating router...")
	router := router.NewRouter(store, config, propagator)

	if config.Role == "slave" {
		go client.StartInReplicaMode(config, router)
	}

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("Failed to accept connection: ", err.Error())
			continue
		}
		go serveConnection(conn, router)
	}
}

func serveConnection(conn net.Conn, router *router.Router) {
	defer conn.Close()

	parser := resp.NewParser(conn)

	for {
		cmdParts, err := parser.ReadCommand()
		if err != nil {
			if errors.Is(err, io.EOF) {
				log.Println("Client closed the connection")
			} else {
				log.Println("Error reading command:", err)
			}
			break
		}
		router.Route(conn, cmdParts)
	}
}
