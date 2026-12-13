// Command server — бинарник демона snmp-mqtt-gw.
//
// Вся логика в internal/server: main только запускает Run() и возвращает
// его код выхода (см. документацию Run).
package main

import (
	"os"

	"github.com/gogi0001/snmp-mqtt-gw/internal/server"
)

// main передаёт код возврата Run() оболочке и systemd.
func main() {
	os.Exit(server.Run())
}
