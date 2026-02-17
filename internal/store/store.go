package store

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"path"
	"strconv"
	"sync"
	"time"

	"github.com/codecrafters-io/redis-starter-go/internal/config"
)

const (
	rdbMagicString = "REDIS"
	rdbVersion     = "0011"
)

type StoreEntry struct {
	Value  string
	Expiry time.Time
}

type Store struct {
	data   map[string]StoreEntry
	mu     sync.RWMutex
	config *config.Config
}

func NewStore(c *config.Config) *Store {
	return &Store{
		data:   make(map[string]StoreEntry),
		config: c,
	}
}

func (s *Store) Set(key, value string, expiry time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = StoreEntry{
		Value:  value,
		Expiry: expiry,
	}
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	entry, ok := s.data[key]
	s.mu.RUnlock()

	if !ok {
		return "", false
	}
	if !entry.Expiry.IsZero() && time.Now().After(entry.Expiry) {
		s.mu.Lock()
		_, ok := s.data[key]
		if ok {
			delete(s.data, key)
		}
		s.mu.Unlock()
		return "", false
	}
	return entry.Value, true
}

func (s *Store) Delete(key string) {
	s.mu.Lock()
	defer s.mu.RUnlock()
	delete(s.data, key)
}

func (s *Store) Save() error {
	log.Println("Starting RDB save...")
	path := path.Join(s.config.Dir, s.config.DbFilename)
	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("failed to create RDB file: %w", err)
	}
	defer file.Close()

	w := bufio.NewWriter(file)

	// RDB header
	if _, err := w.WriteString(rdbMagicString); err != nil {
		return err
	}
	if _, err := w.WriteString(rdbVersion); err != nil {
		return err
	}
	// Database selector
	if err := w.WriteByte(0xFE); err != nil {
		return err
	}
	if err := w.WriteByte(0); err != nil {
		return err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	now := time.Now()
	for key, entry := range s.data {
		if !entry.Expiry.IsZero() && now.After(entry.Expiry) {
			continue
		}

		if !entry.Expiry.IsZero() {
			if err := w.WriteByte(0xFC); err != nil {
				return err
			}
			expiryMs := uint64(entry.Expiry.UnixMilli())
			if err := binary.Write(w, binary.LittleEndian, expiryMs); err != nil {
				return err
			}
		}
		if err := w.WriteByte(0x00); err != nil {
			return err
		}
		if err := writeLengthPrefixedString(w, key); err != nil {
			return err
		}
		if err := writeLengthPrefixedString(w, entry.Value); err != nil {
			return err
		}
	}
	if err := w.WriteByte(0xFF); err != nil {
		return err
	}
	log.Println("RDB save finished successfully.")
	return w.Flush()
}

func (s *Store) Load() error {
	path := path.Join(s.config.Dir, s.config.DbFilename)
	file, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			log.Println("RDB file not found, starting with empty state.")
			return nil
		}
		return fmt.Errorf("failed to open RDB file: %w", err)
	}
	defer file.Close()

	log.Println("Loading data from RDB file...")
	r := bufio.NewReader(file)

	header := make([]byte, len(rdbMagicString)+len(rdbVersion))
	if _, err := io.ReadFull(r, header); err != nil {
		return err
	}
	if string(header[:5]) != rdbMagicString ||
		string(header[5:]) != rdbVersion {
		return fmt.Errorf("invalid RDB file format")
	}

	var expiry time.Time
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	for {
		opcode, err := r.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
		switch opcode {
		case 0xFA:
			key, err := readLengthPrefixedString(r)
			if err != nil {
				return err
			}
			value, err := readLengthPrefixedString(r)
			if err != nil {
				return err
			}
			log.Printf("Ignoring AUX field: %s = %s\n", key, value)
		case 0xFB:
			dbSize, err := readLengthEncodedInt(r)
			if err != nil {
				return err
			}
			expiresSize, err := readLengthEncodedInt(r)
			if err != nil {
				return err
			}
			log.Printf(
				"Ignoring RESIZEDB hint: db_size=%d, expires_size=%d\n",
				dbSize,
				expiresSize,
			)
		case 0xFE:
			dbNum, _ := r.ReadByte()
			log.Printf("Selecting database %d\n", dbNum)
		case 0xFC:
			var expiryMs uint64
			if err := binary.Read(r, binary.LittleEndian, &expiryMs); err != nil {
				return err
			}
			expiry = time.UnixMilli(int64(expiryMs))
		case 0x00:
			key, err := readLengthPrefixedString(r)
			if err != nil {
				return err
			}
			value, err := readLengthPrefixedString(r)
			if err != nil {
				return err
			}
			if !expiry.IsZero() && now.After(expiry) {
				expiry = time.Time{}
				continue
			}
			s.data[key] = StoreEntry{Value: value, Expiry: expiry}
			expiry = time.Time{}
		case 0xFF:
			log.Println("RDB load finished.")
			goto end_of_parsing
		default:
			return fmt.Errorf("unknown RDB opcode 0x%x", opcode)
		}
	}
end_of_parsing:
	return nil
}

func (s *Store) Keys(pattern string) ([]string, error) {
	regex, err := globToRegex(pattern)
	if err != nil {
		return nil, fmt.Errorf("invalid pattern syntax")
	}

	matchingKeys := make([]string, 0)

	s.mu.RLock()
	defer s.mu.RUnlock()
	now := time.Now()

	for key, entry := range s.data {
		if !entry.Expiry.IsZero() && now.After(entry.Expiry) {
			continue
		}

		if regex.MatchString(key) {
			matchingKeys = append(matchingKeys, key)
		}
	}
	return matchingKeys, nil
}

func writeLengthPrefixedString(w io.Writer, s string) error {
	num, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return writePlainString(w, s)
	}

	if num >= math.MinInt8 && num <= math.MaxInt8 {
		buff := []byte{0b11000000, byte(int8(num))}
		_, err := w.Write(buff)
		return err
	}
	if num >= math.MinInt16 && num <= math.MaxInt16 {
		buff := make([]byte, 3)
		buff[0] = 0b11000001
		binary.LittleEndian.PutUint16(buff[1:], uint16(int16(num)))
		_, err := w.Write(buff)
		return err
	}
	if num >= math.MinInt32 && num <= math.MaxInt32 {
		buff := make([]byte, 5)
		buff[0] = 0b11000010
		binary.LittleEndian.PutUint32(buff[1:], uint32(int32(num)))
		_, err := w.Write(buff)
		return err
	}

	// If number is too big try to save it as string
	return writePlainString(w, s)
}

func writePlainString(w io.Writer, s string) error {
	length := len(s)
	buff := make([]byte, 0, 5)

	if length <= 63 { // 00xxxxxx
		buff = append(buff, byte(length))
	} else if length <= 16383 { // 01xxxxxx xxxxxxxx
		buff = append(buff, byte((length>>8)|0b01000000))
		buff = append(buff, byte(length&0b11111111))
	} else {
		buff = append(buff, 0b10000000)
		lenBytes := make([]byte, 4)
		binary.BigEndian.PutUint32(lenBytes, uint32(length))
		buff = append(buff, lenBytes...)
	}

	if _, err := w.Write(buff); err != nil {
		return err
	}
	_, err := w.Write([]byte(s))
	return err
}

func readLengthEncodedInt(r io.Reader) (int, error) {
	firstByteArr := make([]byte, 1)
	if _, err := io.ReadFull(r, firstByteArr); err != nil {
		return 0, err
	}
	firstByte := firstByteArr[0]
	twoMsb := firstByte >> 6

	switch twoMsb {
	case 0x00:
		return int(firstByte & 0x3F), nil
	case 0x01:
		secondByteArr := make([]byte, 1)
		if _, err := io.ReadFull(r, secondByteArr); err != nil {
			return 0, err
		}
		return (int(firstByte&0x3F) << 8) | int(secondByteArr[0]), nil
	case 0x02:
		lenBytes := make([]byte, 4)
		if _, err := io.ReadFull(r, lenBytes); err != nil {
			return 0, err
		}
		return int(binary.BigEndian.Uint32(lenBytes)), nil
	default:
		return 0, fmt.Errorf(
			"unexpected special format (0b11xxxxxx) when readling a length",
		)
	}
}

func readLengthPrefixedString(r io.Reader) (string, error) {
	firstByteArr := make([]byte, 1)
	if _, err := io.ReadFull(r, firstByteArr); err != nil {
		return "", err
	}
	firstByte := firstByteArr[0]

	twoMsb := firstByte >> 6
	var length uint32

	switch twoMsb {
	case 0x00:
		length = uint32(firstByte & 0x3F)
	case 0x01:
		secondByteArr := make([]byte, 1)
		if _, err := io.ReadFull(r, secondByteArr); err != nil {
			return "", err
		}
		length = (uint32(firstByte&0x3F) << 8) | uint32(secondByteArr[0])
	case 0x02:
		lenBytes := make([]byte, 4)
		if _, err := io.ReadFull(r, lenBytes); err != nil {
			return "", err
		}
		length = binary.BigEndian.Uint32(lenBytes)
	case 0x03:
		specialFormat := firstByte & 0x3F
		switch specialFormat {
		case 0: // int8
			valByte := make([]byte, 1)
			if _, err := io.ReadFull(r, valByte); err != nil {
				return "", err
			}
			return strconv.Itoa(int(int8(valByte[0]))), nil

		case 1: // int16
			valByte := make([]byte, 2)
			if _, err := io.ReadFull(r, valByte); err != nil {
				return "", err
			}
			return strconv.Itoa(
				int(int16(binary.LittleEndian.Uint16(valByte))),
			), nil
		case 2: // int32
			valBytes := make([]byte, 4)
			if _, err := io.ReadFull(r, valBytes); err != nil {
				return "", err
			}
			return strconv.Itoa(
				int(int32(binary.LittleEndian.Uint32(valBytes))),
			), nil
		case 3: // compressed string
			return "", fmt.Errorf("compressed string not supported")
		default:
			return "", fmt.Errorf(
				"unknown special string encoding format: %d",
				specialFormat,
			)
		}
	}
	buff := make([]byte, length)
	if _, err := io.ReadFull(r, buff); err != nil {
		return "", err
	}
	return string(buff), nil
}
