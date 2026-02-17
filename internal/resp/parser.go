package resp

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// type Command struct {
// 	Name string
// 	Args []string
// }

type parser struct {
	buff *bufio.Reader
}

func NewParser(conn io.Reader) *parser {
	buff := bufio.NewReaderSize(conn, 256)
	return &parser{
		buff,
	}
}

func (p *parser) ReadCommand() ([]string, error) {
	dataType, err := p.buff.ReadByte()
	if err != nil {
		return nil, err
	}
	if dataType != '*' {
		return nil, fmt.Errorf("expected array ('*'), got: %q", dataType)
	}

	arrayLen, err := p.readInt()
	if err != nil {
		return nil, err
	}

	commandPart := make([]string, arrayLen)
	for i := 0; i < arrayLen; i++ {
		part, err := p.readBulkString()
		if err != nil {
			return nil, err
		}
		commandPart[i] = part
	}
	if len(commandPart) == 0 {
		return nil, fmt.Errorf("got empty command")
	}
	return commandPart, nil
}

func (p *parser) readLine() (string, error) {
	line, err := p.buff.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(line, "\r\n"), nil
}

func (p *parser) readInt() (int, error) {
	line, err := p.readLine()
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(line)
}

func (p *parser) readBulkString() (string, error) {
	dataType, err := p.buff.ReadByte()
	if err != nil {
		return "", err
	}
	if dataType != '$' {
		return "", fmt.Errorf("expected ('$'), got: %q", dataType)
	}

	length, err := p.readInt()
	if err != nil {
		return "", err
	}

	data := make([]byte, length)
	_, err = io.ReadFull(p.buff, data)
	if err != nil {
		return "", err
	}
	p.readLine()
	return string(data), nil
}
