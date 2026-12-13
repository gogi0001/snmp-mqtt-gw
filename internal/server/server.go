// Package server — точка сборки демона: читает конфигурацию, поднимает
// MQTT-клиент и по одному обработчику на каждое SNMP-устройство.
//
// Жизненный цикл: SIGINT/SIGTERM — штатная остановка (отмена контекстов,
// ожидание горутин, отключение от брокера), SIGHUP — перечитывание конфига:
// удалённые устройства останавливаются, новые запускаются, изменённые
// перезапускаются, неизменные продолжают опрос без паузы.
package server

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"reflect"
	"sync"
	"syscall"

	"github.com/gogi0001/snmp-mqtt-gw/internal/config"
	"github.com/gogi0001/snmp-mqtt-gw/internal/logging"
	"github.com/gogi0001/snmp-mqtt-gw/internal/message"
	"github.com/gogi0001/snmp-mqtt-gw/internal/mqtt"
	"github.com/gogi0001/snmp-mqtt-gw/internal/snmp"
	"github.com/okzk/sdnotify"
)

const (
	MCORE_SMG_VER             string = "0.1.0" // версия в логе при старте
	MCORE_MQTT_CHANNEL_BUFFER int    = 10      // буфер очереди устройство → MQTT
	MCORE_SNMP_MAX_RETRIES    int    = 3       // ретраи Get() в gosnmp
)

// runningDevice — запущенный экземпляр устройства со своим контекстом,
// чтобы его можно было остановить при перезагрузке конфигурации, не трогая
// остальные. done закрывается, когда Handler устройства вернулся.
type runningDevice struct {
	device *snmp.Device
	config snmp.Configuration // конфигурация, с которой экземпляр запущен
	cancel context.CancelFunc
	done   chan struct{} // закрывается, когда Handler устройства завершился
}

// deviceConfigChanged сообщает, отличается ли конфигурация, с которой устройство
// сейчас работает, от новой. Изменения требуют перезапуска экземпляра.
func deviceConfigChanged(running, next *snmp.Configuration) bool {
	return !reflect.DeepEqual(running, next)
}

// reloadManager владеет всем состоянием демона: загруженной конфигурацией,
// реестром работающих устройств, MQTT-клиентом и очередью сообщений.
//
// mu защищает configuration и devices; обработчики устройств его не берут,
// поэтому замена конфигурации не блокирует опрос.
type reloadManager struct {
	mu            sync.RWMutex
	configPath    string                    // путь к JSON-конфигу, перечитывается по SIGHUP
	configuration *config.Configuration     // текущая конфигурация
	devices       map[string]*runningDevice // активные устройства по имени
	commander     *mqtt.Commander
	msgQueue      chan *message.Message // общая очередь для всех устройств
	ctx           context.Context       // родительский контекст всех горутин
	cancel        context.CancelFunc
	wg            sync.WaitGroup // ждёт все горутины при остановке
}

// newReloadManager читает конфигурацию и создаёт менеджер, но ничего не
// запускает: MQTT и устройства поднимает start().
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

// start поднимает MQTT-клиент, обработчик очереди и все устройства из
// текущей конфигурации. Ошибка создания MQTT-клиента фатальна; ошибка
// конфигурации отдельного устройства логируется, остальные стартуют.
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
			slog.Error("device configuration error", "device", deviceConfig.Name, "err", err)
			continue
		}
	}
	rm.mu.Unlock()

	return nil
}

// startDevice регистрирует устройство и запускает его Handler в отдельной
// горутине со своим контекстом. Вызывать с захваченным rm.mu: метод меняет
// rm.devices.
//
// Горутина учитывается в rm.wg (остановка через shutdown) и закрывает
// rd.done, по которому reload ждёт фактического завершения экземпляра.
func (rm *reloadManager) startDevice(deviceConfig *snmp.Configuration) error {
	device, err := snmp.NewDevice(deviceConfig)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(rm.ctx)
	rd := &runningDevice{
		device: device,
		config: *deviceConfig,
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

	slog.Info("device started",
		"device", deviceConfig.Name,
		"address", deviceConfig.Address,
		"port", deviceConfig.Port,
		"snmp_version", deviceConfig.SnmpVersion,
		"channels", len(deviceConfig.Channels),
		"poll_interval_ms", deviceConfig.PollInterval,
	)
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
	slog.Debug("device stopping", "device", name)
	return rd
}

// reload перечитывает конфигурацию и приводит набор работающих устройств
// в соответствие с ней. Если файл не читается, работающие устройства
// остаются как есть.
//
// Три фазы:
//  1. под rm.mu: заменить configuration, отменить контексты удалённых
//     и изменившихся устройств, собрать список новых и перезапускаемых;
//  2. вне блокировки: дождаться завершения старых экземпляров, чтобы одно
//     устройство не опрашивалось двумя горутинами и не писало дважды в топик;
//  3. под rm.mu: запустить новые и перезапускаемые устройства.
func (rm *reloadManager) reload() error {
	slog.Info("reloading configuration", "path", rm.configPath)

	// Загружаем новую конфигурацию
	newConfig, err := config.NewConfiguration(rm.configPath)
	if err != nil {
		return fmt.Errorf("failed to reload configuration: %w", err)
	}

	// Собираем устройства из новой конфигурации
	newDevices := make(map[string]*snmp.Configuration, len(newConfig.Devices))
	for i := range newConfig.Devices {
		newDevices[newConfig.Devices[i].Name] = &newConfig.Devices[i]
	}

	rm.mu.Lock()
	rm.configuration = newConfig

	// Останавливаем удалённые и изменившиеся устройства
	var stopping []*runningDevice
	for name, rd := range rm.devices {
		newDeviceConfig, exists := newDevices[name]
		switch {
		case !exists:
			slog.Info("device removed from configuration", "device", name)
			if stopped := rm.stopDeviceLocked(name); stopped != nil {
				stopping = append(stopping, stopped)
			}
		case deviceConfigChanged(&rd.config, newDeviceConfig):
			slog.Info("device configuration changed, restarting", "device", name)
			if stopped := rm.stopDeviceLocked(name); stopped != nil {
				stopping = append(stopping, stopped)
			}
		}
	}

	// Новые и перезапускаемые устройства (изменившиеся уже убраны из реестра)
	var starting []*snmp.Configuration
	for i := range newConfig.Devices {
		deviceConfig := &newConfig.Devices[i]
		if _, exists := rm.devices[deviceConfig.Name]; !exists {
			starting = append(starting, deviceConfig)
		}
	}
	rm.mu.Unlock()

	// Дожидаемся остановки старых экземпляров вне блокировки: иначе две горутины
	// одновременно опрашивают одно устройство и публикуют в один топик.
	for _, rd := range stopping {
		<-rd.done
	}

	rm.mu.Lock()
	for _, deviceConfig := range starting {
		if _, exists := rm.devices[deviceConfig.Name]; exists {
			continue
		}
		if err := rm.startDevice(deviceConfig); err != nil {
			slog.Error("failed to start device", "device", deviceConfig.Name, "err", err)
		}
	}
	rm.mu.Unlock()

	slog.Info("configuration reloaded", "path", rm.configPath, "devices", len(newConfig.Devices))
	return nil
}

// shutdown штатно останавливает демон: отменяет контексты (устройства и
// обработчик очереди завершаются сами), ждёт все горутины и только после
// этого отключается от брокера, чтобы последние сообщения успели уйти.
func (rm *reloadManager) shutdown() {
	slog.Info("shutting down")
	rm.cancel() // отменяет контексты всех устройств и обработчика очереди
	rm.wg.Wait()
	if rm.commander != nil {
		rm.commander.Close()
	}
	slog.Info("shutdown complete")
}

// Run — точка входа демона: разбирает флаги, включает логирование, поднимает
// менеджер и обрабатывает сигналы до остановки.
//
// Флаги: -config (путь к JSON, по умолчанию config.json) и -debug (уровень
// Debug в логах; то же самое можно включить полем "debug": true в конфиге).
//
// Коды возврата: 0 — штатная остановка по SIGINT/SIGTERM, 1 — не удалось
// создать MQTT-клиент, 6 — конфигурация не прочитана (EXIT_NOTCONFIGURED).
func Run() int {
	configFile := flag.String("config", "config.json", "Config file location")
	debug := flag.Bool("debug", false, "Enable debugging")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Daemon params:\n")
		flag.PrintDefaults()
	}
	flag.Parse()

	// Логи идут в stderr: journald забирает поток, уровень — Info или Debug.
	logging.Setup(*debug)

	slog.Info("starting snmp-mqtt-gw",
		"version", MCORE_SMG_VER,
		"config", *configFile,
		"debug", *debug,
	)

	// Создаем менеджер перезагрузки
	rm, err := newReloadManager(*configFile)
	if err != nil {
		slog.Error("failed to load configuration", "path", *configFile, "err", err)
		return 6 // EXIT_NOTCONFIGURED
	}

	// Уровень из конфига включается, если флаг -debug не задан.
	if rm.configuration.Debug && !*debug {
		logging.Setup(true)
	}
	slog.Debug("configuration loaded",
		"path", *configFile,
		"devices", len(rm.configuration.Devices),
		"base_topic", rm.configuration.Mqtt.BaseTopic,
	)

	// Запускаем менеджер
	if err := rm.start(); err != nil {
		slog.Error("failed to start server", "err", err)
		return 1
	}

	// Настраиваем обработку сигналов
	sigs := make(chan os.Signal, 3)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)

	slog.Info("server started, waiting for signals")
	sdnotify.Ready()

	// Основной цикл обработки сигналов
	for sig := range sigs {
		switch sig {
		case syscall.SIGINT, syscall.SIGTERM:
			slog.Info("signal received, shutting down", "signal", sig.String())
			rm.shutdown()
			return 0
		case syscall.SIGHUP:
			slog.Info("signal received, reloading configuration", "signal", sig.String())
			if err := rm.reload(); err != nil {
				slog.Error("failed to reload configuration", "path", rm.configPath, "err", err)
			}
		}
	}

	return 0
}
