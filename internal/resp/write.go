package resp

import (
	"bytes"
	"fmt"
	"io"
	"strconv"
)

type ErrorType string

const (
	DefaultError   ErrorType = "ERR"
	WrongTypeError ErrorType = "WRONGTYPE"
)

const CRLF = "\r\n"

func WriteSimpleString(w io.Writer, input string) error {
	_, err := fmt.Fprintf(w, "+%s%s", input, CRLF)
	return err
}

func WriteSimpleError(w io.Writer, input string, errType ErrorType) error {
	_, err := fmt.Fprintf(w, "-%s %s%s", errType, input, CRLF)
	return err
}

func WriteBulkString(w io.Writer, input string) error {
	length := len(input)
	var err error
	if length == 0 {
		_, err = fmt.Fprintf(w, "$-1%s", CRLF)
	} else {
		_, err = fmt.Fprintf(w, "$%d%s%s%s", len(input), CRLF, input, CRLF)
	}
	return err
}

func WriteArray[T any](w io.Writer, params []T) error {
	var buff bytes.Buffer
	buff.WriteString("*" + strconv.Itoa(len(params)) + CRLF)
	for _, value := range params {
		v := any(value)
		switch typedValue := v.(type) {
		case string:
			err := WriteBulkString(&buff, typedValue)
			if err != nil {
				return err
			}
		}
	}
	_, err := buff.WriteTo(w)
	return err
}
