package main

import (
	"fmt"
	"log"
	"os"
	"time"

	"github.com/gosnmp/gosnmp"
)

func main() {
	snmpserver := &gosnmp.GoSNMP{
		Target:    "192.168.0.239",
		Port:      161,
		Community: "k12_ro",
		Version:   gosnmp.Version1,
		Timeout:   time.Duration(2) * time.Second,
		Retries:   3,
		Logger:    gosnmp.NewLogger(log.New(os.Stdout, "", 0)),
		// MaxRepetitions: 10,
	}

	err := snmpserver.Connect()
	if err != nil {
		log.Fatalf("could not connect to server. err: %s", err)
	}
	log.Printf("socket ready to request")
	var oids []string
	// oids = append(oids, "1.3.6.1.4.1.40418.2.4.4.1.0")
	oids = append(oids, "1.3.6.1.4.1.40418.2.4.4.2.2.0")
	oids = append(oids, "1.3.6.1.4.1.40418.2.4.4.2.4.0")
	// oids = append(oids, "1.3.6.1.4.1.40418.2.4.4.2.6.0")
	// oids = append(oids, "1.3.6.1.4.1.40418.2.4.4.2.8.0")
	// oids = append(oids, "1.3.6.1.4.1.40418.2.4.4.2.10.0")
	result, err := snmpserver.Get(oids) // Get() accepts up to g.MAX_OIDS

	if err != nil {
		// Отрабатываем ошибку запроса данных
		log.Fatalf("request error: %s", err)
	}
	log.Println("\n\n")
	for _, variable := range result.Variables {
		var s string

		switch variable.Type {
		case gosnmp.OctetString:
			// fmt.Fprintf(os.Stdout,"string: %s\n", string(variable.Value.([]byte)))
			s = string(variable.Value.([]byte))
		default:
			s = fmt.Sprintf("%d", gosnmp.ToBigInt(variable.Value))
		}
		log.Printf("got variable %s\t= %s", variable.Name, s)
	}

}
