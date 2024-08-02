package channel

import "github.com/gosnmp/gosnmp"

type DeviceChannel struct {
	Name     string
	Oid      string
	Scale    float64
	Variable *gosnmp.SnmpPDU
}
