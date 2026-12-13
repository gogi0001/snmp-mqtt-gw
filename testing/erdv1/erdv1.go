// Command erdv1 — ручная диагностика SNMP-агента: один Get() по нескольким
// OID с выводом типа и значения. Адрес, community и список OID зашиты в код,
// поэтому бинарник не для продакшена, а для разовой проверки устройства:
//
//	go run ./testing/erdv1
package main

import (
	"fmt"
	"log"
	"os"
	"time"

	"github.com/gosnmp/gosnmp"
)

// main опрашивает одно устройство и печатает полученные переменные.
func main() {
	// Параметры тестового агента; при проверке другого устройства меняются здесь.
	snmpserver := &gosnmp.GoSNMP{
		Target:    "192.0.2.10",
		Port:      161,
		Community: "public",
		Version:   gosnmp.Version1,
		Timeout:   time.Duration(2) * time.Second,
		Retries:   3,
		Logger:    gosnmp.NewLogger(log.New(os.Stdout, "", 0)),
	}

	err := snmpserver.Connect()
	if err != nil {
		log.Fatalf("could not connect to server. err: %s", err)
	}
	log.Printf("socket ready to request")

	// OID для опроса: закомментированные строки — остальные каналы того же устройства.
	var oids []string
	oids = append(oids, "1.3.6.1.4.1.40418.2.4.4.2.2.0")
	oids = append(oids, "1.3.6.1.4.1.40418.2.4.4.2.4.0")

	result, err := snmpserver.Get(oids) // Get() accepts up to g.MAX_OIDS
	if err != nil {
		log.Fatalf("request error: %s", err)
	}

	log.Println()

	// Строки печатаются как есть, числа — через ToBigInt, чтобы покрыть
	// Integer, Counter32, Gauge32, TimeTicks и прочие числовые типы.
	for _, variable := range result.Variables {
		var s string

		switch variable.Type {
		case gosnmp.OctetString:
			s = string(variable.Value.([]byte))
		default:
			s = fmt.Sprintf("%d", gosnmp.ToBigInt(variable.Value))
		}
		log.Printf("got variable %s	= %s", variable.Name, s)
	}
}
