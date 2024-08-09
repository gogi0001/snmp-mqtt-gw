package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	gosnmp "github.com/gosnmp/gosnmp"
	"github.com/okzk/sdnotify"
)

const (
	MCORE_SMG_VER             string = "0.1.0"
	MCORE_MQTT_CHANNEL_BUFFER int    = 10
	MCORE_SNMP_MAX_RETRIES    int    = 3
)

type DeviceChannelConfiguration struct {
	Name  string  `json:"name"`
	Oid   string  `json:"oid"`
	Scale float64 `json:"scale,omitempty"`
}

type DeviceConfiguration struct {
	Name         string                       `json:"name"`
	Address      string                       `json:"address"`
	Port         int                          `json:"port"`
	Community    string                       `json:"community"`
	SnmpVersion  string                       `json:"snmp_version"`
	SnmpTimeout  int                          `json:"snmp_timeout"`
	PollInterval int                          `json:"poll_interval"`
	Channels     []DeviceChannelConfiguration `json:"channels"`
}

type MqttConfiguration struct {
	Server    string `json:"server"`
	User      string `json:"user"`
	Password  string `json:"password"`
	BaseTopic string `json:"base_topic"`
	ClientID  string `json:"client_id"`
	Ca        string `json:"ca"`
	Key       string `json:"key"`
	Cert      string `json:"cert"`
	KeepAlive int    `json:"keep_alive"`
	Version   int    `json:"version"`
}

type Confiruration struct {
	Debug   bool                  `json:"debug"`
	Mqtt    MqttConfiguration     `json:"mqtt"`
	Devices []DeviceConfiguration `json:"devices"`
}

type DeviceChannel struct {
	Name     string
	Oid      string
	Scale    float64
	Variable *gosnmp.SnmpPDU
}

type SnmpDevice struct {
	Name         string
	Address      string
	Port         int
	Community    string
	SnmpVersion  string
	SnmpTimeout  int
	PollInterval int
	Channels     []DeviceChannel
	Server       *gosnmp.GoSNMP
	Ready        bool
	sent         time.Time
	latency      time.Duration
}

var Devices []*SnmpDevice

type SnmpChannelMessage struct {
	Topic string
	Msg   string
}

// var MessagesQueue = make(chan *SnmpChannelMessage, MCORE_MQTT_CHANNEL_BUFFER)

func ReadConfiguration(_confName string) (conf *Confiruration, err error) {
	var r io.Reader
	if r, err = os.Open(_confName); err != nil {
		fmt.Fprintf(os.Stderr, "can't open config file %s: %s", _confName, err)
		os.Exit(6) // EXIT_NOTCONFIGURED, see https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html#Process_Exit_Codes
	}
	conf = &Confiruration{}
	if err = json.NewDecoder(r).Decode(conf); err != nil {
		fmt.Fprintf(os.Stderr, "cannot parse config file %s: %s", _confName, err)
		os.Exit(6) // EXIT_NOTCONFIGURED
	}

	return
}

func NewSnmpDevice(_conf *DeviceConfiguration) (device *SnmpDevice, err error) {
	device = &SnmpDevice{
		Name:         _conf.Name,
		Address:      _conf.Address,
		Port:         _conf.Port,
		Community:    _conf.Community,
		SnmpVersion:  _conf.SnmpVersion,
		SnmpTimeout:  _conf.SnmpTimeout,
		PollInterval: _conf.PollInterval,
		Ready:        false,
	}
	for i, _chanConf := range _conf.Channels {
		channel := &DeviceChannel{
			Name:  _chanConf.Name,
			Oid:   _chanConf.Oid,
			Scale: _chanConf.Scale,
		}
		device.Channels = append(device.Channels, *channel)
		fmt.Fprintf(os.Stdout, "\t% d) %s (%.3f)\n", i+1, channel.Name, channel.Scale)
	}

	version := map[string]gosnmp.SnmpVersion{
		"1":  gosnmp.Version1,
		"2c": gosnmp.Version2c,
		"3":  gosnmp.Version3,
	}

	device.Server = &gosnmp.GoSNMP{
		Target:    device.Address,
		Port:      uint16(device.Port),
		Community: device.Community,
		Version:   version[device.SnmpVersion],
		Timeout:   time.Duration(device.SnmpTimeout) * time.Second,
		Retries:   MCORE_SNMP_MAX_RETRIES,
		Logger:    gosnmp.NewLogger(nil),
		// MaxRepetitions: 10,
	}
	// device.Server.Logger = gosnmp.NewLogger(log.New(os.Stdout, "", 0))
	// device.Server.AppOpts = make(map[string]interface{})
	// device.Server.AppOpts["c"] = true
	device.Server.OnSent = func(gs *gosnmp.GoSNMP) {
		device.sent = time.Now()
	}
	device.Server.OnRecv = func(gs *gosnmp.GoSNMP) {
		device.latency = time.Since(device.sent)
	}

	return
}

func (_device *SnmpDevice) GetChannelByOid(_oid string) (channel *DeviceChannel, err error) {
	for _, ch := range _device.Channels {
		if (_oid == ch.Oid) || (_oid == ("." + ch.Oid)) {
			channel = &ch
			return
		}
	}
	err = fmt.Errorf("can't find oid %s", _oid)
	return
}

func (_device *SnmpDevice) Connect() (err error) {
	err = _device.Server.Connect()
	if err != nil {
		fmt.Fprintf(os.Stderr, "could not connect to %s (%s). err: %v\n", _device.Name, _device.Address, err)
		return
	}
	fmt.Fprintf(os.Stdout, "socket for %s (%s) ready to request\n", _device.Name, _device.Address)
	_device.Ready = true // Считаем сокет рабочим. Поскольку UDP, об ошибках узнаем только при запросе.
	// defer _device.Server.Conn.Close()
	return
}

func (_device *SnmpDevice) Handler(_commander *MqttCommander) {
	for {
		// Проверяем состояние соединения. Если не подключено, пробуем подключиться.
		if !_device.Ready {
			err := _device.Connect()
			if err != nil {
				fmt.Fprintf(os.Stdout, "next attempt to connect to %s after %d secs. err: %s\n", _device.Name, _device.SnmpTimeout, err)
				time.Sleep(time.Duration(_device.PollInterval) * time.Millisecond)
				continue
			}
		}

		// Теперь - полезная работа. Запрашиваем данные.

		var oids []string
		// var oidNames = make(map[string]string)
		for _, _channel := range _device.Channels {
			oids = append(oids, _channel.Oid)
			// oidNames["."+_channel.Oid] = _channel.Name
		}

		result, err2 := _device.Server.Get(oids) // Get() accepts up to g.MAX_OIDS

		if err2 != nil {
			// Отрабатываем ошибку запроса данных
			fmt.Fprintf(os.Stderr, "device %s Get() err: %v\n", _device.Name, err2)

			var mqttMessage SnmpChannelMessage = SnmpChannelMessage{
				Msg:   "{ \"error\":\"" + string(err2.Error()) + "\"}",
				Topic: _device.Name + "/error",
			}
			fmt.Fprintf(os.Stdout, "device %s request failed\n", _device.Name)
			_commander.MsgQueue <- &mqttMessage

			time.Sleep(time.Duration(_device.PollInterval) * time.Millisecond)
			continue
		}

		var jsonChannels []string

		for _, variable := range result.Variables {
			channel, err := _device.GetChannelByOid(variable.Name)
			if err != nil {
				fmt.Fprintf(os.Stderr, "oid %s excluded. err %s\n", variable.Name, err)
				continue
			}
			// log.Sprintf("%s", channel.Name)
			channel.Variable = &variable

			// the Value of each variable returned by Get() implements
			// interface{}. You could do a type switch...
			switch variable.Type {
			case gosnmp.OctetString:
				// fmt.Fprintf(os.Stdout,"string: %s\n", string(variable.Value.([]byte)))
				var s string = fmt.Sprintf("\"%s\" : \"%s\"", channel.Name, string(variable.Value.([]byte)))
				jsonChannels = append(jsonChannels, s)
			default:
				// ... or often you're just interested in numeric values.
				// ToBigInt() will return the Value as a BigInt, for plugging
				// into your calculations.
				// fmt.Fprintf(os.Stdout,"number: %d\n", gosnmp.ToBigInt(variable.Value))
				var strChannel string
				value := gosnmp.ToBigInt(variable.Value)
				if channel.Scale != 0 {
					valFloat, _ := value.Float64()
					valFloat = valFloat * channel.Scale
					strChannel = fmt.Sprintf("\"%s\" : %.2f", channel.Name, valFloat)
				} else {
					strChannel = fmt.Sprintf("\"%s\" : %d", channel.Name, value)
				}

				jsonChannels = append(jsonChannels, strChannel)
			}
		}

		// Теперь пакуем к отправке пакет json
		var jsonPayload string = "{" + strings.Join(jsonChannels, ",") + "}"

		// fmt.Fprintf(os.Stdout,"sending payload: %s", jsonPayload)
		var topic string = _device.Name
		var mqttMessage SnmpChannelMessage = SnmpChannelMessage{
			Msg:   jsonPayload,
			Topic: topic,
		}
		fmt.Fprintf(os.Stdout, "device %s request is done in %s\n", _device.Name, _device.latency)
		_commander.MsgQueue <- &mqttMessage
		time.Sleep(time.Duration(_device.PollInterval) * time.Millisecond)

	}
}

type MqttCommander struct {
	Ready      bool
	MqttClient mqtt.Client
	BaseTopic  string
	MsgQueue   chan *SnmpChannelMessage
}

func NewMqttCommander(_conf *MqttConfiguration) (_commander *MqttCommander, err error) {

	var messagePubHandler mqtt.MessageHandler = func(client mqtt.Client, msg mqtt.Message) {
		fmt.Fprintf(os.Stdout, "received message: %s from topic: %s\n", msg.Payload(), msg.Topic())
	}

	opts := mqtt.NewClientOptions()
	opts.OnConnect = func(client mqtt.Client) {
		fmt.Fprintf(os.Stdout, "connected to broker\n")
		// _commander.Ready = true
	}
	opts.OnConnectionLost = func(client mqtt.Client, err error) {
		fmt.Fprintf(os.Stderr, "lost connection to broker: %s\n", err)
		_commander.Ready = false
	}
	opts.AutoReconnect = true
	opts.SetDefaultPublishHandler(messagePubHandler)

	opts.AddBroker(_conf.Server)

	if _conf.User != "" {
		fmt.Fprintf(os.Stdout, "\tuser:\t%s\n", _conf.User)
		opts.SetUsername(_conf.User)
	}
	if _conf.Password != "" {
		fmt.Fprintf(os.Stdout, "\tpassword:\t%s\n", _conf.Password)
		opts.SetPassword(_conf.Password)
	}
	if _conf.ClientID != "" {
		fmt.Fprintf(os.Stdout, "\tclient_id:\t%s\n", _conf.ClientID)
		opts.SetClientID(_conf.ClientID)
	}

	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		err = fmt.Errorf("can't connect to broker %s. Reason: %s", _conf.Server, token.Error())
		return
	}

	_commander = &MqttCommander{
		MqttClient: client,
		BaseTopic:  _conf.BaseTopic,
		MsgQueue:   make(chan *SnmpChannelMessage, MCORE_MQTT_CHANNEL_BUFFER),
		Ready:      true,
	}

	fmt.Fprintf(os.Stdout, "mqtt client %s is ready\n", _conf.Server)
	return
}

func (_comm *MqttCommander) MessagesQueueHandler() {
	for m := range _comm.MsgQueue {
		if _comm.Ready {
			topic := _comm.BaseTopic + "/" + m.Topic
			token := _comm.MqttClient.Publish(topic, 0, false, m.Msg)
			go func() {
				_ = token.Wait() // Can also use '<-t.Done()' in releases > 1.2.0
				if token.Error() != nil {
					fmt.Fprintf(os.Stderr, "failed to send to %s: %s\n", topic, token.Error())
				} else {
					fmt.Fprintf(os.Stdout, "sent to %s ok\n", topic)
				}
			}()
		}
	}
}

func main() {
	var err error
	ctx := context.Background()
	// go func() {
	// 	tick := time.Tick(30 * time.Second)
	// 	for {
	// 		<-tick
	// 		fmt.Fprintf(os.Stdout, ">> watchdog reporting >>")
	// 		err = sdnotify.Watchdog()
	// 		if err != nil {
	// 			fmt.Fprintf(os.Stderr, "Unable to send watchdog signal...")
	// 			os.Exit(1)
	// 		}
	// 	}
	// }()
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	done := make(chan bool, 1)
	go func() {
		for {
			select {
			case s := <-sigs:
				switch s {
				case syscall.SIGINT, syscall.SIGTERM:
					fmt.Fprintf(os.Stdout, "Got SIGINT/SIGTERM, exiting.")
					done <- true
				case syscall.SIGHUP:
					fmt.Fprintf(os.Stdout, "Got SIGHUP, reloading option is unusable. Make full restart!")
				}
			case <-ctx.Done():
				fmt.Fprintf(os.Stdout, "Done with context.")
				os.Exit(0)
			}
		}
	}()

	fmt.Fprintln(os.Stdout, "MCORE presents SNMP-MQTT-GW ver.", MCORE_SMG_VER)
	// mqtt.DEBUG = log.New(os.Stderr, "DEBUG    ", log.Ltime)

	configFile := flag.String("config", "config.json", "Config file location")
	debug := flag.Bool("debug", false, "Enable debugging")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Daemon params:\n")
		flag.PrintDefaults()
	}
	flag.Parse()

	if *debug {
		fmt.Fprintln(os.Stdout, "Debug ENABLED")
	}

	fmt.Fprintf(os.Stdout, "Running with:\n\tConfiguration:\t%s\n\tDebug:\t%t\n", *configFile, *debug)

	configuration, _ := ReadConfiguration(*configFile)

	commander, err := NewMqttCommander(&configuration.Mqtt)
	if err != nil {
		fmt.Fprintf(os.Stderr, "can't create new commander on server %s: %s\n", configuration.Mqtt.Server, err)
		os.Exit(6) // EXIT_NOTCONFIGURED, see https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html#Process_Exit_Codes
	}

	for _, deviceConfig := range configuration.Devices {
		fmt.Fprintf(os.Stdout, "configuring device %s...\n", deviceConfig.Name)
		if device, err := NewSnmpDevice(&deviceConfig); err != nil {
			fmt.Fprintf(os.Stderr, "Device %s configuration error: %s\n", deviceConfig.Name, err)
		} else {
			// Создан новый объкт device
			go device.Handler(commander)
			Devices = append(Devices, device)
		}
	}

	go commander.MessagesQueueHandler()
	fmt.Fprintf(os.Stdout, "running loops until something kills us!\n\n")
	err = sdnotify.Ready()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Ready Notify fails: %s\n", err)
	}
	<-done
}
