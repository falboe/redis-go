package handler

import (
	"fmt"
	"strconv"
	"time"

	"github.com/codecrafters-io/redis-starter-go/internal/resp"
)

func HandleWait(ctx *CommandContext) {
	if len(ctx.Args) != 2 {
		resp.WriteSimpleError(
			ctx.Writer,
			"wrong number of arguments for 'wait' command",
			resp.DefaultError,
		)

		return
	}
	numReplicas, err1 := strconv.Atoi(ctx.Args[0])
	timeoutMs, err2 := strconv.Atoi(ctx.Args[1])
	if err1 != nil || err2 != nil {
		resp.WriteSimpleError(
			ctx.Writer,
			"value is not an integer or out of range",
			resp.DefaultError,
		)
		return
	}

	syncedCount, ackChannels := ctx.Propagator.GetReplicasForWait(numReplicas)
	if syncedCount >= numReplicas {
		ctx.Writer.Write([]byte(fmt.Sprintf(":%d%s", syncedCount, resp.CRLF)))
		return
	}

	ctx.Propagator.BroadcastAck()

	timeout := time.After(time.Duration(timeoutMs) * time.Millisecond)

	for i := 0; i < len(ackChannels); i++ {
		select {
		case <-ackChannels[i]:
			syncedCount, _ = ctx.Propagator.GetReplicasForWait(numReplicas)
			if syncedCount >= numReplicas {
				ctx.Writer.Write(
					[]byte(fmt.Sprintf(":%d%s", syncedCount, resp.CRLF)),
				)
				return
			}
		case <-timeout:
			syncedCount, _ = ctx.Propagator.GetReplicasForWait(numReplicas)
			ctx.Writer.Write(
				[]byte(fmt.Sprintf(":%d%s", syncedCount, resp.CRLF)),
			)
			return
		}
	}

	syncedCount, _ = ctx.Propagator.GetReplicasForWait(numReplicas)
	ctx.Writer.Write([]byte(fmt.Sprintf(":%d%s", syncedCount, resp.CRLF)))
}
