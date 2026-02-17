package handler

import (
	"encoding/hex"
	"fmt"

	"github.com/codecrafters-io/redis-starter-go/internal/resp"
)

const emptyRDBFileHex = "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2"

func HandlePsync(ctx *CommandContext) {
	replID := ctx.Config.MasterReplID
	replOffset := ctx.Config.MasterReplOffset

	fullresyncResponse := fmt.Sprintf("FULLRESYNC %s %d", replID, replOffset)
	if err := resp.WriteSimpleString(ctx.Writer, fullresyncResponse); err != nil {
		fmt.Printf("Error writing FULLRESYNC response: %v\n", err)
		return
	}

	rdfFileBytes, err := hex.DecodeString(emptyRDBFileHex)
	if err != nil {
		fmt.Printf("Error decoding empty RDB file hex: %v\n", err)
		return
	}

	rdbResponse := make([]byte, 0)
	rdbResponse = append(
		rdbResponse,
		[]byte(fmt.Sprintf("$%d%s", len(rdfFileBytes), resp.CRLF))...)
	rdbResponse = append(rdbResponse, rdfFileBytes...)

	if _, err := ctx.Writer.Write(rdbResponse); err != nil {
		fmt.Printf("Error writing RDB file to replica: %v\n", err)
		return
	}
	ctx.Propagator.AddReplica(ctx.Writer)
	fmt.Println("Sent empty RDB file to replica")
}
