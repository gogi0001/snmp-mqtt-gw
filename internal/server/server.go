package server

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/gogi0001/snmp-mqtt-gw/internal/config"
	"github.com/gogi0001/snmp-mqtt-gw/internal/message"
	"github.com/gogi0001/snmp-mqtt-gw/internal/mqtt"
	"github.com/gogi0001/snmp-mqtt-gw/internal/snmp"
	"github.com/okzk/sdnotify"
)

const (
	MCORE_SMG_VER             string = "0.1.0"
	MCORE_MQTT_CHANNEL_BUFFER int    = 10
	MCORE_SNMP_MAX_RETRIES    int    = 3
)

// reloadManager управляет перезагрузкой конфигурации
type reloadManager struct {
	mu            sync.RWMutex
	configPath    string
	configuration *config.Configuration
	devices       map[string]*snmp.Device // активные устройства по имени
	commander     *mqtt.Commander
	msgQueue      chan *message.Message
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
}

func newReloadManager(configPath string) (*reloadManager, error) {
	configuration, err := config.NewConfiguration(configPath)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	
	return &reloadManager{
		configPath:    configPath,
		configuration: configuration,
		devices:       make(map[string]*snmp.Device),
		msgQueue:      make(chan *message.Message, MCORE_MQTT_CHANNEL_BUFFER),
		ctx:           ctx,
		cancel:        cancel,
	}, nil
}

func (rm *reloadManager) start() error {
	// Создаем MQTT commander
	commander, err := mqtt.NewCommander(rm.ctx, &rm.configuration.Mqtt)
	if err != nil {
		return fmt.Errorf("can't create MQTT commander: %w", err)
	}
	rm.commander = commander

	// Запускаем обработчик очереди сообщений
	rm.wg.Add(1)
	go func() {
		defer rm.wg.Done()
		rm.commander.MessagesQueueHandler(rm.ctx, rm.msgQueue)
	}()

	// Запускаем устройства
	rm.mu.Lock()
	for _, deviceConfig := range rm.configuration.Devices {
		if err := rm.startDevice(&deviceConfig); err != nil {
			fmt.Fprintf(os.Stderr, "Device %s configuration error: %s\n", deviceConfig.Name, err)
			continue
		}
	}
	rm.mu.Unlock()

	return nil
}

func (rm *reloadManager) startDevice(deviceConfig *snmp.Configuration) error {
	device, err := snmp.NewDevice(deviceConfig)
	if err != nil {
		return err
	}

	rm.wg.Add(1)
	go func(d *snmp.Device) {
		defer rm.wg.Done()
		d.Handler(rm.ctx, rm.msgQueue)
	}(device)

	rm.devices[deviceConfig.Name] = device
	fmt.Fprintf(os.Stdout, "Device %s started\n", deviceConfig.Name)
	return nil
}

func (rm *reloadManager) stopDevice(name string) {
	rm.mu.Lock()
	if _, exists := rm.devices[name]; exists {
		// Устройство остановится само при отмене контекста
		delete(rm.devices, name)
		fmt.Fprintf(os.Stdout, "Device %s marked for removal\n", name)
	}
	rm.mu.Unlock()
}

func (rm *reloadManager) reload() error {
	fmt.Fprintf(os.Stdout, "Reloading configuration from %s\n", rm.configPath)
	
	// Загружаем новую конфигурацию
	newConfig, err := config.NewConfiguration(rm.configPath)
	if err != nil {
		return fmt.Errorf("failed to reload configuration: %w", err)
	}

	rm.mu.Lock()
	defer rm.mu.Unlock()

	// Обновляем конфигурацию
	rm.configuration = newConfig

	// Собираем устройства из новой конфигурации
	newDevices := make(map[string]bool)
	for _, deviceConfig := range newConfig.Devices {
		newDevices[deviceConfig.Name] = true
	}

	// Останавливаем устройства, которых нет в новой конфигурации
	for name := range rm.devices {
		if !newDevices[name] {
			rm.stopDevice(name)
		}
	}

	// Запускаем новые устройства
	for _, deviceConfig := range newConfig.Devices {
		if _, exists := rm.devices[deviceConfig.Name]; !exists {
			if err := rm.startDevice(&deviceConfig); err != nil {
				fmt.Fprintf(os.Stderr, "Failed to start device %s: %s\n", deviceConfig.Name, err)
			}
		} else {
			fmt.Fprintf(os.Stdout, "Device %s already running\n", deviceConfig.Name)
		}
	}

	fmt.Fprintf(os.Stdout, "Configuration reloaded successfully\n")
	return nil
}

func (rm *reloadManager) shutdown() {
	fmt.Fprintf(os.Stdout, "Shutting down reload manager...\n")
	rm.cancel()
	rm.wg.Wait()
	if rm.commander != nil {
		rm.commander.Close()
	}
	fmt.Fprintf(os.Stdout, "Reload manager shut down\n")
}

func Run() int {
	configFile := flag.String("config", "config.json", "Config file location")
	debug := flag.Bool("debug", false, "Enable debugging")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Daemon params:\n")
		flag.PrintDefaults()
	}
	flag.Parse()

	fmt.Fprintf(os.Stdout, "Running with:\n	Configuration:	%s\n	Debug:	%t\n", *configFile, *debug)
	fmt.Fprintln(os.Stdout, "MCORE presents SNMP-MQTT-GW ver.", MCORE_SMG_VER)

	// Создаем менеджер перезагрузки
	rm, err := newReloadManager(*configFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to load configuration: %s\n", err)
		return 6 // EXIT_NOTCONFIGURED
	}

	// Запускаем менеджер
	if err := rm.start(); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to start server: %s\n", err)
		return 1
	}

	// Настраиваем обработку сигналов
	sigs := make(chan os.Signal, 3)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)

	fmt.Fprintf(os.Stdout, "Server started. Waiting for signals...\n\n")
	sdnotify.Ready()

	// Основной цикл обработки сигналов
	for sig := range sigs {
		switch sig {
		case syscall.SIGINT, syscall.SIGTERM:
			fmt.Fprintf(os.Stderr, "Received %s. Initiating graceful shutdown...\n", sig)
			rm.shutdown()
			fmt.Fprintf(os.Stdout, "All goroutines stopped. Exiting.\n")
			return 0
		case syscall.SIGHUP:
			fmt.Fprintf(os.Stdout, "Received SIGHUP. Reloading configuration...\n")
			if err := rm.reload(); err != nil {
				fmt.Fprintf(os.Stderr, "Failed to reload configuration: %s\n", err)
			} else {
				fmt.Fprintf(os.Stdout, "Configuration reloaded successfully\n")
			}
		}
	}

	// Этот код никогда не выполнится, т.к. range по закрытому каналу завершит цикл
	return 0
}
