package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/joho/godotenv"
)

type serviceMetadata struct {
	Name        string
	DisplayName string
	Description string
	EnvPath     string
}

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)
	log.SetOutput(os.Stdout)

	envFlag := flag.String("env", ".env", "percorso del file .env di configurazione")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Utilizzo: %s [-env percorso/.env] [run|install|uninstall|start|stop|status]\n\n", filepath.Base(os.Args[0]))
		fmt.Fprintln(os.Stderr, "Comandi:")
		fmt.Fprintln(os.Stderr, "  run        Esegue il servizio (automatico sotto SCM Windows o interattivo da console)")
		fmt.Fprintln(os.Stderr, "  install    Installa il servizio su Windows Server (richiede privilegi Amministratore)")
		fmt.Fprintln(os.Stderr, "  uninstall  Arresta e disinstalla il servizio da Windows Server")
		fmt.Fprintln(os.Stderr, "  start      Avvia il servizio Windows installato")
		fmt.Fprintln(os.Stderr, "  stop       Arresta il servizio Windows installato")
		fmt.Fprintln(os.Stderr, "  status     Mostra lo stato corrente del servizio Windows")
		fmt.Fprintln(os.Stderr, "\nOpzioni:")
		flag.PrintDefaults()
	}
	flag.Parse()

	cmd := "run"
	if flag.NArg() > 0 {
		cmd = strings.ToLower(strings.TrimSpace(flag.Arg(0)))
	}

	isSvc, err := isRunningAsWindowsService()
	if err != nil {
		log.Fatalf("ERRORE rilevamento contesto Windows Service: %v", err)
	}

	envPath, err := resolveEnvPath(*envFlag, isSvc)
	if err != nil {
		log.Fatalf("ERRORE percorso .env: %v", err)
	}

	switch cmd {
	case "run":
		if err := executeRun(envPath, isSvc); err != nil {
			log.Fatalf("ERRORE: %v", err)
		}
	case "install":
		meta, err := loadServiceMetadataForInstall(envPath)
		if err != nil {
			log.Fatalf("ERRORE: %v", err)
		}
		if err := installWindowsService(meta.Name, meta.DisplayName, meta.Description, meta.EnvPath); err != nil {
			log.Fatalf("ERRORE installazione servizio: %v", err)
		}
	case "uninstall", "remove":
		meta := loadServiceMetadataBestEffort(envPath)
		if err := uninstallWindowsService(meta.Name); err != nil {
			log.Fatalf("ERRORE disinstallazione servizio: %v", err)
		}
	case "start":
		// Valida che il .env sia completo prima di avviare il servizio Windows.
		cfg, err := loadConfigFromEnvFile(envPath)
		if err != nil {
			log.Fatalf("ERRORE configurazione .env: %v", err)
		}
		if err := startWindowsService(cfg.ServiceName); err != nil {
			log.Fatalf("ERRORE avvio servizio: %v", err)
		}
	case "stop":
		meta := loadServiceMetadataBestEffort(envPath)
		if err := stopWindowsService(meta.Name); err != nil {
			log.Fatalf("ERRORE arresto servizio: %v", err)
		}
	case "status":
		meta := loadServiceMetadataBestEffort(envPath)
		if err := statusWindowsService(meta.Name); err != nil {
			log.Fatalf("ERRORE stato servizio: %v", err)
		}
	default:
		flag.Usage()
		os.Exit(2)
	}
}

func executeRun(envPath string, isSvc bool) error {
	cfg, err := loadConfigFromEnvFile(envPath)
	if err != nil {
		return err
	}

	logCloser, err := setupLogging(cfg.LogFile, !isSvc)
	if err != nil {
		return err
	}
	if logCloser != nil {
		defer logCloser.Close()
	}

	if isSvc {
		return runAsWindowsService(cfg)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("[INFO] Esecuzione in modalita console (PID=%d, env=%s). Premere Ctrl+C per arrestare.", os.Getpid(), cfg.EnvPath)
	runner := newServiceRunner(cfg, logReporter{})
	return runner.Run(ctx)
}

func setupLogging(logFilePath string, alsoStdout bool) (io.Closer, error) {
	if logFilePath == "" {
		if alsoStdout {
			log.SetOutput(os.Stdout)
		}
		return nil, nil
	}
	if err := os.MkdirAll(filepath.Dir(logFilePath), 0755); err != nil {
		return nil, fmt.Errorf("creazione directory log %s: %w", filepath.Dir(logFilePath), err)
	}
	f, err := os.OpenFile(logFilePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("apertura file di log %s: %w", logFilePath, err)
	}
	if alsoStdout {
		log.SetOutput(io.MultiWriter(os.Stdout, f))
	} else {
		log.SetOutput(f)
	}
	return f, nil
}

func loadServiceMetadataForInstall(envPath string) (serviceMetadata, error) {
	if _, err := os.Stat(envPath); err != nil {
		return serviceMetadata{}, fmt.Errorf("file .env non trovato in %s: creare e configurare il file prima dell'installazione", envPath)
	}
	_ = godotenv.Overload(envPath)
	return serviceMetadata{
		Name:        valueOr(os.Getenv("SERVICE_NAME"), defaultServiceName),
		DisplayName: valueOr(os.Getenv("SERVICE_DISPLAY_NAME"), defaultServiceDisplay),
		Description: valueOr(os.Getenv("SERVICE_DESCRIPTION"), defaultServiceDesc),
		EnvPath:     envPath,
	}, nil
}

func loadServiceMetadataBestEffort(envPath string) serviceMetadata {
	_ = godotenv.Overload(envPath)
	return serviceMetadata{
		Name:        valueOr(os.Getenv("SERVICE_NAME"), defaultServiceName),
		DisplayName: valueOr(os.Getenv("SERVICE_DISPLAY_NAME"), defaultServiceDisplay),
		Description: valueOr(os.Getenv("SERVICE_DESCRIPTION"), defaultServiceDesc),
		EnvPath:     envPath,
	}
}
