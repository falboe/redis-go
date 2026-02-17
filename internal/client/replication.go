package client

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
	"strings"

	"github.com/codecrafters-io/redis-starter-go/internal/config"
	"github.com/codecrafters-io/redis-starter-go/internal/replication"
	"github.com/codecrafters-io/redis-starter-go/internal/resp"
	"github.com/codecrafters-io/redis-starter-go/internal/router"
)

type countingReader struct {
	reader io.Reader
	count  int64
}

func (c *countingReader) Read(input []byte) (n int, err error) {
	n, err = c.reader.Read(input)
	c.count += int64(n)
	return
}

func StartInReplicaMode(c *config.Config, r *router.Router) {
	masterAddr := fmt.Sprintf("%s:%s", c.MasterHost, c.MasterPort)
	log.Printf("Replica connecting to master at %s...", masterAddr)

	conn, err := net.Dial("tcp", masterAddr)
	if err != nil {
		log.Printf("Failed to connect to master: %v", err)
		return
	}
	ctx := &replication.HandshakeContext{
		Conn:   conn,
		Reader: bufio.NewReader(conn),
		Config: c,
	}

	ping := &replication.PingStep{}
	replconfPort := &replication.ReplconfPortStep{}
	replconfCapa := &replication.ReplconfCapaStep{}
	psync := &replication.PsyncStep{}

	ping.SetNext(replconfPort).SetNext(replconfCapa).SetNext(psync)
	log.Println("Starting replication handshake...")
	if err := ping.Execute(ctx); err != nil {
		log.Printf("Replication handshake failed: %v", err)
		conn.Close()
		return
	}
	log.Println("Replication handshare completed successfully.")
	listenForMasterCommands(ctx, r)
}

func listenForMasterCommands(
	ctx *replication.HandshakeContext,
	r *router.Router,
) {
	counterReader := &countingReader{reader: ctx.Conn}
	parser := resp.NewParser(counterReader)
	for {
		offsetBeforeRead := counterReader.count

		cmdParts, err := parser.ReadCommand()
		if err != nil {
			if errors.Is(err, io.EOF) {
				log.Println("Master closed the connection")
			} else {
				log.Printf("Error reading command from master: %v", err)
			}
			break
		}
		if strings.ToUpper(cmdParts[0]) == "REPLCONF" && len(cmdParts) > 1 &&
			strings.ToUpper(cmdParts[1]) == "GETACK" {
			log.Println("Received REPLCONF GETACK from master.")

			var buff bytes.Buffer
			offsetString := strconv.Itoa(int(offsetBeforeRead))
			if err := resp.WriteArray(&buff, []string{"REPLCONF", "ACK", offsetString}); err != nil {
				log.Printf("Failed to build REPLCONF response: %v", err)
				break
			}
			if _, err := ctx.Conn.Write(buff.Bytes()); err != nil {
				log.Printf("Failed to send ACK to master: %v", err)
				break
			}
			log.Printf("Sent ACK with offset %d to master", offsetBeforeRead)
			continue
		}
		r.Route(ctx.Conn, cmdParts)
	}
}
