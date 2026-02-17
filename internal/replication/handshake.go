package replication

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"

	"github.com/codecrafters-io/redis-starter-go/internal/config"
	"github.com/codecrafters-io/redis-starter-go/internal/resp"
)

type HandshakeContext struct {
	Conn   net.Conn
	Reader *bufio.Reader
	Config *config.Config
}

type IHandshakeStep interface {
	Execute(ctx *HandshakeContext) error
	SetNext(step IHandshakeStep) IHandshakeStep
}

type baseStep struct {
	next IHandshakeStep
}

func (b *baseStep) SetNext(step IHandshakeStep) IHandshakeStep {
	b.next = step
	return step
}

func (b *baseStep) executeNext(ctx *HandshakeContext) error {
	if b.next != nil {
		return b.next.Execute(ctx)
	}
	return nil
}

type PingStep struct {
	baseStep
}

func (p *PingStep) Execute(ctx *HandshakeContext) error {
	var buff bytes.Buffer
	if err := resp.WriteArray(&buff, []string{"PING"}); err != nil {
		return err
	}
	if err := sendCommandAndWait(ctx, buff.Bytes(), "+PONG"); err != nil {
		return fmt.Errorf("PING step failed: %w", err)
	}
	return p.executeNext(ctx)
}

type ReplconfPortStep struct {
	baseStep
}

func (r *ReplconfPortStep) Execute(ctx *HandshakeContext) error {
	var buff bytes.Buffer
	if err := resp.WriteArray(
		&buff,
		[]string{"REPLCONF", "listening-port", ctx.Config.Port},
	); err != nil {
		return err
	}
	if err := sendCommandAndWait(ctx, buff.Bytes(), "+OK"); err != nil {
		return fmt.Errorf("REPLCONF port step failer: %w", err)
	}
	return r.executeNext(ctx)
}

type ReplconfCapaStep struct {
	baseStep
}

func (r *ReplconfCapaStep) Execute(ctx *HandshakeContext) error {
	var buff bytes.Buffer
	if err := resp.WriteArray(&buff, []string{"REPLCONF", "capa", "psync2"}); err != nil {
		return err
	}
	if err := sendCommandAndWait(ctx, buff.Bytes(), "+OK"); err != nil {
		return fmt.Errorf("REPLCONF capa step failed: %w", err)
	}
	return r.executeNext(ctx)
}

type PsyncStep struct {
	baseStep
}

func (p *PsyncStep) Execute(ctx *HandshakeContext) error {
	var buff bytes.Buffer
	if err := resp.WriteArray(&buff, []string{"PSYNC", "?", "-1"}); err != nil {
		return err
	}
	if _, err := ctx.Conn.Write(buff.Bytes()); err != nil {
		return fmt.Errorf("PSYNC step failed: %w", err)
	}

	fullresyncResp, err := ctx.Reader.ReadString('\n')
	if err != nil {
		return fmt.Errorf("failed to read FULLRESYNC response: %w", err)
	}
	fmt.Printf("Received from master: %s", fullresyncResp)

	if _, err := ctx.Reader.ReadByte(); err != nil {
		return fmt.Errorf("failed to read RDB length prefix: %w", err)
	}

	lengthStr, err := ctx.Reader.ReadString('\n')
	if err != nil {
		return fmt.Errorf("failed toread RDB length: %w", err)
	}

	length, _ := strconv.Atoi(lengthStr)
	rdbFile := make([]byte, length)
	if _, err := io.ReadFull(ctx.Reader, rdbFile); err != nil {
		return fmt.Errorf("failed to read RDB file content: %w", err)
	}
	fmt.Printf("Received RDB file of length %d\n", len(rdbFile))

	return p.executeNext(ctx)
}

func sendCommandAndWait(
	ctx *HandshakeContext,
	command []byte,
	expectedResponse string,
) error {
	if _, err := ctx.Conn.Write(command); err != nil {
		return fmt.Errorf("failed to send command: %w", err)
	}
	res, err := ctx.Reader.ReadString('\n')
	if err != nil {
		return fmt.Errorf("failed to read response: %w", err)
	}
	if strings.TrimSpace(res) != expectedResponse {
		return fmt.Errorf(
			"unexpected response: got %q, want %q",
			strings.TrimSpace(res),
			expectedResponse,
		)
	}
	return nil
}
