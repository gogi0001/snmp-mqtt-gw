package main

import (
	"os"

	"github.com/gogi0001/snmp-mqtt-gw/internal/server"
)

func main() {
	os.Exit(server.Run())
}
