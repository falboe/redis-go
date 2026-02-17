package config

import (
	"crypto/rand"
	"encoding/hex"
	"flag"
	"log"
	"os"
	"strings"
)

type Config struct {
	Port       string
	Dir        string
	DbFilename string

	Role             string
	MasterHost       string
	MasterPort       string
	MasterReplID     string
	MasterReplOffset int
}

func (c *Config) IsMaster() bool {
	return c.Role == "master"
}

func ParseFlags() *Config {
	c := &Config{
		MasterReplOffset: 0,
	}

	fs := flag.NewFlagSet("redis-server", flag.ExitOnError)

	fs.StringVar(
		&c.Dir,
		"dir",
		"/tmp/redis-files",
		"Redis snapshot directory",
	)
	fs.StringVar(
		&c.DbFilename,
		"dbfilename",
		"dump.rdb",
		"Redis snapshot file name",
	)
	fs.StringVar(
		&c.Port,
		"port",
		"6379",
		"Redis port to listening",
	)

	replicaOf := fs.String(
		"replicaof",
		"",
		"Master server address in the format 'host port'",
	)
	fs.Parse(os.Args[1:])

	if *replicaOf != "" {
		parts := strings.Split(*replicaOf, " ")
		c.Role = "slave"
		c.MasterHost = parts[0]
		c.MasterPort = parts[1]
	} else {
		c.Role = "master"
		randomBytes := make([]byte, 20)
		if _, err := rand.Read(randomBytes); err != nil {
			log.Fatalf("Failed to generate replication ID: %v", err)
		}
		c.MasterReplID = hex.EncodeToString(randomBytes)
		log.Printf("Master Replication ID: %s", c.MasterReplID)
	}
	return c
}

func NewConfig() *Config {
	c := &Config{}
	return c
}
