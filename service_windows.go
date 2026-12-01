//go:build windows

package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/windows/svc"
	"golang.org/x/sys/windows/svc/debug"
	"golang.org/x/sys/windows/svc/eventlog"
	"golang.org/x/sys/windows/svc/mgr"
)

const (
	eventIDStartup  = 1000
	eventIDInfo     = 1001
	eventIDWarn     = 2000
	eventIDError    = 3000
	eventIDShutdown = 1002
)

type windowsEventReporter struct {
	elog debug.Log
}

func (w windowsEventReporter) Info(msg string) {
	log.Printf("[INFO] %s", msg)
	if w.elog != nil {
		_ = w.elog.Info(eventIDInfo, msg)
	}
}

func (w windowsEventReporter) Warn(msg string) {
	log.Printf("[WARN] %s", msg)
	if w.elog != nil {
		_ = w.elog.Warning(eventIDWarn, msg)
	}
}

func (w windowsEventReporter) Error(msg string) {
	log.Printf("[ERROR] %s", msg)
	if w.elog != nil {
		_ = w.elog.Error(eventIDError, msg)
	}
}

type windowsServiceHandler struct {
	cfg  Config
	elog debug.Log
}

func (h *windowsServiceHandler) Execute(_ []string, requests <-chan svc.ChangeRequest, status chan<- svc.Status) (bool, uint32) {
	const acceptedCmds = svc.AcceptStop | svc.AcceptShutdown

	status <- svc.Status{State: svc.StartPending}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reporter := windowsEventReporter{elog: h.elog}
	if h.elog != nil {
		_ = h.elog.Info(eventIDStartup, fmt.Sprintf("Servizio %s avviato (env=%s)", h.cfg.ServiceName, h.cfg.EnvPath))
	}

	runner := newServiceRunner(h.cfg, reporter)
	errCh := make(chan error, 1)
	go func() {
		errCh <- runner.Run(ctx)
	}()

	status <- svc.Status{State: svc.Running, Accepts: acceptedCmds}

	for {
		select {
		case runErr := <-errCh:
			status <- svc.Status{State: svc.StopPending}
			if runErr != nil {
				reporter.Error(fmt.Sprintf("Servizio %s terminato con errore: %v", h.cfg.ServiceName, runErr))
				return true, 1
			}
			if h.elog != nil {
				_ = h.elog.Info(eventIDShutdown, fmt.Sprintf("Servizio %s arrestato.", h.cfg.ServiceName))
			}
			return false, 0

		case req := <-requests:
			switch req.Cmd {
			case svc.Interrogate:
				status <- req.CurrentStatus
			case svc.Stop, svc.Shutdown:
				log.Printf("[INFO] Ricevuta richiesta SCM di arresto (%d) per %s", req.Cmd, h.cfg.ServiceName)
				status <- svc.Status{State: svc.StopPending}
				cancel()

				stopTimer := time.NewTimer(35 * time.Second)
				select {
				case runErr := <-errCh:
					stopTimer.Stop()
					if runErr != nil && !errors.Is(runErr, context.Canceled) {
						reporter.Error(fmt.Sprintf("Errore durante l'arresto del servizio: %v", runErr))
						return true, 1
					}
				case <-stopTimer.C:
					reporter.Warn("Timeout in attesa della chiusura ordinata del worker.")
				}

				if h.elog != nil {
					_ = h.elog.Info(eventIDShutdown, fmt.Sprintf("Servizio %s arrestato correttamente.", h.cfg.ServiceName))
				}
				return false, 0
			default:
				log.Printf("[WARN] Comando SCM non gestito: %d", req.Cmd)
			}
		}
	}
}

func isRunningAsWindowsService() (bool, error) {
	return svc.IsWindowsService()
}

func runAsWindowsService(cfg Config) error {
	var elog debug.Log
	if el, err := eventlog.Open(cfg.ServiceName); err == nil {
		elog = el
		defer el.Close()
	}
	handler := &windowsServiceHandler{
		cfg:  cfg,
		elog: elog,
	}
	return svc.Run(cfg.ServiceName, handler)
}

func installWindowsService(serviceName, displayName, description, envPath string) error {
	exePath, err := executableAbsPath()
	if err != nil {
		return err
	}

	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("connessione Service Control Manager (eseguire come Amministratore): %w", err)
	}
	defer m.Disconnect()

	existing, err := m.OpenService(serviceName)
	if err == nil {
		existing.Close()
		return fmt.Errorf("il servizio %q esiste gia", serviceName)
	}

	svcCfg := mgr.Config{
		StartType:   mgr.StartAutomatic,
		DisplayName: displayName,
		Description: description,
	}
	serviceArgs := []string{"-env", envPath, "run"}

	s, err := m.CreateService(serviceName, exePath, svcCfg, serviceArgs...)
	if err != nil {
		return fmt.Errorf("creazione servizio %q: %w", serviceName, err)
	}
	defer s.Close()

	// Configura il riavvio automatico su Windows Server in caso di caduta imprevista del processo.
	recoveryActions := []mgr.RecoveryAction{
		{Type: mgr.ServiceRestart, Delay: 5 * time.Second},
		{Type: mgr.ServiceRestart, Delay: 15 * time.Second},
		{Type: mgr.ServiceRestart, Delay: 30 * time.Second},
	}
	if err := s.SetRecoveryActions(recoveryActions, 86400); err != nil {
		log.Printf("[WARN] Impossibile configurare le recovery actions per %s: %v", serviceName, err)
	} else {
		_ = s.SetRecoveryActionsOnNonCrashFailures(true)
	}

	if err := eventlog.InstallAsEventCreate(serviceName, eventlog.Error|eventlog.Warning|eventlog.Info); err != nil {
		log.Printf("[WARN] Registrazione sorgente Event Log per %s: %v", serviceName, err)
	}

	fmt.Printf("Servizio %q installato correttamente.\n  Eseguibile: %s\n  File .env:  %s\n", serviceName, exePath, envPath)
	return nil
}

func uninstallWindowsService(serviceName string) error {
	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("connessione Service Control Manager (eseguire come Amministratore): %w", err)
	}
	defer m.Disconnect()

	s, err := m.OpenService(serviceName)
	if err != nil {
		return fmt.Errorf("servizio %q non trovato: %w", serviceName, err)
	}
	defer s.Close()

	st, err := s.Query()
	if err == nil && st.State != svc.Stopped {
		fmt.Printf("Arresto del servizio %q in corso...\n", serviceName)
		if _, stopErr := s.Control(svc.Stop); stopErr == nil {
			_ = waitForServiceState(s, svc.Stopped, 30*time.Second)
		}
	}

	if err := s.Delete(); err != nil {
		return fmt.Errorf("rimozione servizio %q: %w", serviceName, err)
	}
	_ = eventlog.Remove(serviceName)

	fmt.Printf("Servizio %q disinstallato correttamente.\n", serviceName)
	return nil
}

func startWindowsService(serviceName string) error {
	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("connessione Service Control Manager (eseguire come Amministratore): %w", err)
	}
	defer m.Disconnect()

	s, err := m.OpenService(serviceName)
	if err != nil {
		return fmt.Errorf("apertura servizio %q: %w", serviceName, err)
	}
	defer s.Close()

	if err := s.Start(); err != nil {
		return fmt.Errorf("avvio servizio %q: %w", serviceName, err)
	}
	if err := waitForServiceState(s, svc.Running, 20*time.Second); err != nil {
		return err
	}
	fmt.Printf("Servizio %q avviato (Running).\n", serviceName)
	return nil
}

func stopWindowsService(serviceName string) error {
	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("connessione Service Control Manager (eseguire come Amministratore): %w", err)
	}
	defer m.Disconnect()

	s, err := m.OpenService(serviceName)
	if err != nil {
		return fmt.Errorf("apertura servizio %q: %w", serviceName, err)
	}
	defer s.Close()

	st, err := s.Query()
	if err != nil {
		return fmt.Errorf("lettura stato servizio %q: %w", serviceName, err)
	}
	if st.State == svc.Stopped {
		fmt.Printf("Il servizio %q e gia fermo (Stopped).\n", serviceName)
		return nil
	}

	if _, err := s.Control(svc.Stop); err != nil {
		return fmt.Errorf("invio comando stop a %q: %w", serviceName, err)
	}
	if err := waitForServiceState(s, svc.Stopped, 35*time.Second); err != nil {
		return err
	}
	fmt.Printf("Servizio %q arrestato (Stopped).\n", serviceName)
	return nil
}

func statusWindowsService(serviceName string) error {
	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("connessione Service Control Manager: %w", err)
	}
	defer m.Disconnect()

	s, err := m.OpenService(serviceName)
	if err != nil {
		return fmt.Errorf("servizio %q non installato o non accessibile: %w", serviceName, err)
	}
	defer s.Close()

	st, err := s.Query()
	if err != nil {
		return fmt.Errorf("lettura stato servizio %q: %w", serviceName, err)
	}
	fmt.Printf("Servizio: %s\nStato:    %s (PID=%d)\n", serviceName, formatServiceState(st.State), st.ProcessId)
	return nil
}

func waitForServiceState(s *mgr.Service, desired svc.State, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		st, err := s.Query()
		if err != nil {
			return fmt.Errorf("verifica stato servizio: %w", err)
		}
		if st.State == desired {
			return nil
		}
		time.Sleep(300 * time.Millisecond)
	}
	return fmt.Errorf("timeout (%s) in attesa dello stato %s", timeout, formatServiceState(desired))
}

func formatServiceState(state svc.State) string {
	switch state {
	case svc.Stopped:
		return "Stopped"
	case svc.StartPending:
		return "StartPending"
	case svc.StopPending:
		return "StopPending"
	case svc.Running:
		return "Running"
	case svc.ContinuePending:
		return "ContinuePending"
	case svc.PausePending:
		return "PausePending"
	case svc.Paused:
		return "Paused"
	default:
		return fmt.Sprintf("Unknown(%d)", state)
	}
}

func executableAbsPath() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("determinazione percorso eseguibile: %w", err)
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	return filepath.Abs(exe)
}
