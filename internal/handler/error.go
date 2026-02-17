package handler

import "fmt"

func InvalidArgumentErrorMessage(cmdName string) string {
	return fmt.Sprintf("Wrong number of arguments for '%s' command", cmdName)
}
