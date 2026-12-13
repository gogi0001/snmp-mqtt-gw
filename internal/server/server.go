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

// runningDevice — запущенный экземпляр устройства со своим контекстом,
// чтобы его можно было остановить при перезагрузке конфигурации, не трогая остальные.
type runningDevice struct {
	device *snmp.Device
	cancel context.CancelFunc
	done   chan struct{} // закрывается, когда Handler устройства завершился
}

// reloadManager управляет перезагрузкой конфигурации
type reloadManager struct {
	mu            sync.RWMutex
	configPath    string
	configuration *config.Configuration
	devices       map[string]*runningDevice // активные устройства по имени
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
		devices:       make(map[string]*runningDevice),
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
	for i := range rm.configuration.Devices {
		deviceConfig := &rm.configuration.Devices[i]
		if err := rm.startDevice(deviceConfig); err != nil {
			fmt.Fprintf(os.Stderr, "Device %s configuration error: %s\n", deviceConfig.Name, err)
			continue
		}
	}
	rm.mu.Unlock()

	return nil
}

// startDevice запускает цикл опроса устройства. Вызывать с захваченным rm.mu.
func (rm *reloadManager) startDevice(deviceConfig *snmp.Configuration) error {
	device, err := snmp.NewDevice(deviceConfig)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(rm.ctx)
	rd := &runningDevice{
		device: device,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	rm.devices[deviceConfig.Name] = rd

	rm.wg.Add(1)
	go func() {
		defer rm.wg.Done()
		defer close(rd.done)
		device.Handler(ctx, rm.msgQueue)
	}()

	fmt.Fprintf(os.Stdout, "Device %s started\n", deviceConfig.Name)
	return nil
}

// stopDeviceLocked отменяет контекст устройства и убирает его из реестра.
// Вызывать с захваченным rm.mu; ожидание завершения — по возвращённому done,
// уже без блокировки: прежний stopDevice брал rm.mu повторно и давал дедлок в reload.
func (rm *reloadManager) stopDeviceLocked(name string) *runningDevice {
	rd, exists := rm.devices[name]
	if !exists {
		return nil
	}
	delete(rm.devices, name)
	rd.cancel()
	fmt.Fprintf(os.Stdout, "Device %s stopping\n", name)
	return rd
}

func (rm *reloadManager) reload() error {
	fmt.Fprintf(os.Stdout, "Reloading configuration from %s\n", rm.configPath)

	// Загружаем новую конфигурацию
	newConfig, err := config.NewConfiguration(rm.configPath)
	if err != nil {
		return fmt.Errorf("failed to reload configuration: %w", err)
	}

	// Собираем устройства из новой конфигурации
	newDevices := make(map[string]bool, len(newConfig.Devices))
	for _, deviceConfig := range newConfig.Devices {
		newDevices[deviceConfig.Name] = true
	}

	rm.mu.Lock()
	rm.configuration = newConfig

	// Останавливаем устройства, которых нет в новой конфигурации
	var stopping []*runningDevice
	for name := range rm.devices {
		if !newDevices[name] {
			if rd := rm.stopDeviceLocked(name); rd != nil {
				stopping = append(stopping, rd)
			}
		}
	}

	// Запускаем новые устройства
	for i := range newConfig.Devices {
		deviceConfig := &newConfig.Devices[i]
		if _, exists := rm.devices[deviceConfig.Name]; exists {
			fmt.Fprintf(os.Stdout, "Device %s already running\n", deviceConfig.Name)
			continue
		}
		if err := rm.startDevice(deviceConfig); err != nil {
			fmt.Fprintf(os.Stderr, "Failed to start device %s: %s\n", deviceConfig.Name, err)
		}
	}
	rm.mu.Unlock()

	// Дожидаемся остановки удалённых устройств вне блокировки.
	for _, rd := range stopping {
		<-rd.done
	}

	fmt.Fprintf(os.Stdout, "Configuration reloaded successfully\n")
	return nil
}

func (rm *reloadManager) shutdown() {
	fmt.Fprintf(os.Stdout, "Shutting down reload manager...\n")
	rm.cancel() // отменяет контексты всех устройств и обработчика очереди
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

	fmt.Fprintf(os.Stdout, "Running with:\n\tConfiguration:\t%s\n\tDebug:\t%t\n", *configFile, *debug)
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

	return 0
}
