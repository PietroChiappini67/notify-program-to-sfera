package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

const (
	defaultMongoDatabase     = "T3_IS"
	defaultMongoCollection   = "program_requests"
	defaultRabbitVhost       = "vsfera"
	defaultRabbitExchange    = "sfera.editorial-integration.events"
	defaultRabbitRoutingKey  = "sfera.editorial-integration.virtual-migration.request"
	defaultServiceName       = "NotifyProgramToSfera"
	defaultServiceDisplay    = "Notify Program to SFERA"
	defaultServiceDesc       = "Legge gli insert dal change stream MongoDB T3_IS.program_requests e li pubblica su RabbitMQ SFERA"
	defaultResumeTokenFile   = "resume_token.json"
	defaultLogFile           = "notify-program-to-sfera.log"
	defaultPublishTimeoutMS  = 30000
	defaultReconnectDelayMS  = 5000
	appIDNotifyProgram       = "NotifyProgramRequest"
)

type Config struct {
	BaseDir string
	EnvPath string

	MongoURI        string
	MongoDatabase   string
	MongoCollection string

	RabbitURL        string
	RabbitHost       string
	RabbitPort       int
	RabbitUser       string
	RabbitPassword   string
	RabbitVhost      string
	RabbitTLS        bool
	RabbitCACert     string
	RabbitExchange   string
	RabbitRoutingKey string

	ServiceName        string
	ServiceDisplayName string
	ServiceDescription string

	ResumeTokenFile string
	LogFile         string
	PublishTimeout  time.Duration
	ReconnectDelay  time.Duration
}

type envLookupFunc func(string) (string, bool)

func osLookupEnv(key string) (string, bool) {
	return os.LookupEnv(key)
}

// resolveEnvPath determina il percorso assoluto del file .env.
// Quando il binario gira come servizio Windows, la directory corrente e C:\Windows\System32:
// i percorsi relativi vengono quindi risolti rispetto alla cartella dell'eseguibile.
func resolveEnvPath(envFlag string, isWindowsService bool) (string, error) {
	trimmed := strings.TrimSpace(envFlag)
	if trimmed == "" {
		trimmed = ".env"
	}
	if filepath.IsAbs(trimmed) {
		return filepath.Clean(trimmed), nil
	}

	exePath, exeErr := os.Executable()
	var exeDir string
	if exeErr == nil {
		if resolvedExe, err := filepath.EvalSymlinks(exePath); err == nil {
			exePath = resolvedExe
		}
		exeDir = filepath.Dir(exePath)
	}

	if isWindowsService && exeDir != "" {
		return filepath.Join(exeDir, filepath.FromSlash(trimmed)), nil
	}

	absCwd, err := filepath.Abs(trimmed)
	if err == nil {
		if _, statErr := os.Stat(absCwd); statErr == nil {
			return absCwd, nil
		}
	}
	if exeDir != "" {
		candidate := filepath.Join(exeDir, filepath.FromSlash(trimmed))
		if _, statErr := os.Stat(candidate); statErr == nil {
			return candidate, nil
		}
	}
	if err != nil {
		return "", fmt.Errorf("risoluzione percorso .env %q: %w", trimmed, err)
	}
	return absCwd, nil
}

func resolveRelativePath(baseDir, value string) string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return ""
	}
	native := filepath.FromSlash(trimmed)
	if filepath.IsAbs(native) || baseDir == "" {
		return filepath.Clean(native)
	}
	return filepath.Join(baseDir, native)
}

func loadConfigFromEnvFile(envPath string) (Config, error) {
	absEnv, err := filepath.Abs(envPath)
	if err != nil {
		return Config{}, fmt.Errorf("percorso .env non valido: %w", err)
	}
	// Overload garantisce che i valori nel .env prevalgano su eventuali variabili di sistema omonime.
	if err := godotenv.Overload(absEnv); err != nil {
		return Config{}, fmt.Errorf("caricamento %s: %w", absEnv, err)
	}
	baseDir := filepath.Dir(absEnv)
	cfg, err := parseConfig(osLookupEnv, baseDir)
	if err != nil {
		return Config{}, err
	}
	cfg.EnvPath = absEnv
	return cfg, nil
}

func parseConfig(lookup envLookupFunc, baseDir string) (Config, error) {
	get := func(key string) string {
		v, _ := lookup(key)
		return v
	}

	mongoDatabase, err := defaultedNonEmpty(lookup, "MONGO_DATABASE", defaultMongoDatabase)
	if err != nil {
		return Config{}, err
	}
	mongoCollection, err := defaultedNonEmpty(lookup, "MONGO_COLLECTION", defaultMongoCollection)
	if err != nil {
		return Config{}, err
	}
	rabbitExchange, err := defaultedNonEmpty(lookup, "RABBITMQ_EXCHANGE", defaultRabbitExchange)
	if err != nil {
		return Config{}, errors.New("RABBITMQ_EXCHANGE non puo essere vuoto: il default exchange non e consentito")
	}
	rabbitRoutingKey, err := defaultedNonEmpty(lookup, "RABBITMQ_ROUTING_KEY", defaultRabbitRoutingKey)
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		BaseDir:            baseDir,
		MongoURI:           strings.TrimSpace(get("MONGO_URI")),
		MongoDatabase:      mongoDatabase,
		MongoCollection:    mongoCollection,
		RabbitCACert:       resolveRelativePath(baseDir, get("RABBITMQ_CA_CERT")),
		RabbitExchange:     rabbitExchange,
		RabbitRoutingKey:   rabbitRoutingKey,
		ServiceName:        valueOr(get("SERVICE_NAME"), defaultServiceName),
		ServiceDisplayName: valueOr(get("SERVICE_DISPLAY_NAME"), defaultServiceDisplay),
		ServiceDescription: valueOr(get("SERVICE_DESCRIPTION"), defaultServiceDesc),
		ResumeTokenFile:    resolveRelativePath(baseDir, valueOr(get("RESUME_TOKEN_FILE"), defaultResumeTokenFile)),
		LogFile:            resolveRelativePath(baseDir, valueOr(get("LOG_FILE"), defaultLogFile)),
	}

	publishTimeoutMS, err := parsePositiveIntOrDefault(get("PUBLISH_TIMEOUT_MS"), defaultPublishTimeoutMS, "PUBLISH_TIMEOUT_MS")
	if err != nil {
		return Config{}, err
	}
	cfg.PublishTimeout = time.Duration(publishTimeoutMS) * time.Millisecond

	reconnectDelayMS, err := parsePositiveIntOrDefault(get("RECONNECT_DELAY_MS"), defaultReconnectDelayMS, "RECONNECT_DELAY_MS")
	if err != nil {
		return Config{}, err
	}
	cfg.ReconnectDelay = time.Duration(reconnectDelayMS) * time.Millisecond

	cfg.RabbitHost = strings.TrimSpace(get("RABBITMQ_HOST"))
	cfg.RabbitUser = strings.TrimSpace(get("RABBITMQ_USER"))
	cfg.RabbitPassword = get("RABBITMQ_PASSWORD")

	var missing []string
	for name, value := range map[string]string{
		"MONGO_URI":         cfg.MongoURI,
		"RABBITMQ_HOST":     cfg.RabbitHost,
		"RABBITMQ_USER":     cfg.RabbitUser,
		"RABBITMQ_PASSWORD": cfg.RabbitPassword,
	} {
		if value == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return Config{}, fmt.Errorf("parametri obbligatori mancanti nel .env: %s", strings.Join(missing, ", "))
	}

	vhost, err := defaultedNonEmpty(lookup, "RABBITMQ_VHOST", defaultRabbitVhost)
	if err != nil {
		return Config{}, err
	}
	cfg.RabbitVhost = vhost

	tlsValue := valueOr(get("RABBITMQ_TLS"), "true")
	useTLS, err := strconv.ParseBool(tlsValue)
	if err != nil {
		return Config{}, fmt.Errorf("RABBITMQ_TLS non valido (%q): usare true o false", tlsValue)
	}
	cfg.RabbitTLS = useTLS

	defaultPort := "5672"
	if useTLS {
		defaultPort = "5671"
	}
	portValue := valueOr(get("RABBITMQ_PORT"), defaultPort)
	port, err := strconv.Atoi(portValue)
	if err != nil || port < 1 || port > 65535 {
		return Config{}, fmt.Errorf("RABBITMQ_PORT non valida: %q", portValue)
	}
	cfg.RabbitPort = port
	cfg.RabbitURL = buildAMQPURL(cfg)

	return cfg, nil
}

func buildAMQPURL(cfg Config) string {
	scheme := "amqp"
	if cfg.RabbitTLS {
		scheme = "amqps"
	}
	escapedVhost := url.PathEscape(cfg.RabbitVhost)
	u := url.URL{
		Scheme:  scheme,
		User:    url.UserPassword(cfg.RabbitUser, cfg.RabbitPassword),
		Host:    net.JoinHostPort(cfg.RabbitHost, strconv.Itoa(cfg.RabbitPort)),
		Path:    "/" + cfg.RabbitVhost,
		RawPath: "/" + escapedVhost,
	}
	return u.String()
}

func buildTLSConfig(serverName, caCertPath string) (*tls.Config, error) {
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
	}
	if caCertPath == "" {
		return tlsCfg, nil
	}
	pemData, err := os.ReadFile(caCertPath)
	if err != nil {
		return nil, fmt.Errorf("lettura certificato CA %s: %w", caCertPath, err)
	}
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(pemData) {
		return nil, fmt.Errorf("il file %s non contiene certificati PEM validi", caCertPath)
	}
	tlsCfg.RootCAs = pool
	return tlsCfg, nil
}

func defaultedNonEmpty(lookup envLookupFunc, key, fallback string) (string, error) {
	val, exists := lookup(key)
	if !exists {
		return fallback, nil
	}
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return "", fmt.Errorf("%s non puo essere vuoto", key)
	}
	return trimmed, nil
}

func parsePositiveIntOrDefault(raw string, fallback int, fieldName string) (int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(trimmed)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s deve essere un intero positivo (valore: %q)", fieldName, raw)
	}
	return n, nil
}

func valueOr(value, fallback string) string {
	if v := strings.TrimSpace(value); v != "" {
		return v
	}
	return fallback
}
