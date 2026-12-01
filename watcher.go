package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const maxReconnectBackoff = 30 * time.Second

type EventReporter interface {
	Info(msg string)
	Warn(msg string)
	Error(msg string)
}

type logReporter struct{}

func (logReporter) Info(msg string)  { log.Printf("[INFO] %s", msg) }
func (logReporter) Warn(msg string)  { log.Printf("[WARN] %s", msg) }
func (logReporter) Error(msg string) { log.Printf("[ERROR] %s", msg) }

type ServiceRunner struct {
	cfg         Config
	state       *StateStore
	reporter    EventReporter
	dialPubFunc func(Config) (*Publisher, error)
}

func newServiceRunner(cfg Config, reporter EventReporter) *ServiceRunner {
	if reporter == nil {
		reporter = logReporter{}
	}
	return &ServiceRunner{
		cfg:         cfg,
		state:       newStateStore(cfg.ResumeTokenFile),
		reporter:    reporter,
		dialPubFunc: dialPublisher,
	}
}

// Run esegue il ciclo principale di ascolto del change stream con riconnessione automatica
// finche il contesto non viene annullato (arresto servizio o segnale di interruzione).
func (r *ServiceRunner) Run(ctx context.Context) error {
	r.reporter.Info(fmt.Sprintf(
		"Avvio watcher MongoDB %s.%s -> RabbitMQ exchange=%s routingKey=%s vhost=%s",
		r.cfg.MongoDatabase, r.cfg.MongoCollection, r.cfg.RabbitExchange, r.cfg.RabbitRoutingKey, r.cfg.RabbitVhost,
	))

	var pub *Publisher
	defer func() {
		if pub != nil {
			pub.Close()
		}
	}()

	attempt := 0
	for {
		if err := ctx.Err(); err != nil {
			r.reporter.Info("Arresto richiesto: chiusura del servizio completata.")
			return nil
		}

		err := r.watchOnce(ctx, &pub)
		if err == nil || errors.Is(err, context.Canceled) {
			r.reporter.Info("Change stream terminato correttamente su richiesta di arresto.")
			return nil
		}

		attempt++
		delay := backoffDuration(r.cfg.ReconnectDelay, attempt, maxReconnectBackoff)
		r.reporter.Error(fmt.Sprintf("Sessione change stream interrotta (tentativo=%d): %v. Riconnessione tra %s", attempt, err, delay))

		if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
			return nil
		}
	}
}

func (r *ServiceRunner) watchOnce(ctx context.Context, pub **Publisher) error {
	clientOpts := options.Client().ApplyURI(r.cfg.MongoURI)
	client, err := mongo.Connect(clientOpts)
	if err != nil {
		return fmt.Errorf("connessione MongoDB: %w", err)
	}
	defer func() {
		discCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = client.Disconnect(discCtx)
	}()

	pingCtx, cancelPing := context.WithTimeout(ctx, 15*time.Second)
	err = client.Ping(pingCtx, nil)
	cancelPing()
	if err != nil {
		return fmt.Errorf("ping MongoDB: %w", err)
	}

	// Verifica preliminare anche della connessione a RabbitMQ all'avvio della sessione.
	if err := r.ensurePublisher(ctx, pub); err != nil {
		return err
	}

	cp, hasCheckpoint, err := r.state.Load()
	if err != nil {
		return err
	}
	if !hasCheckpoint {
		if opTime, ok := fetchClusterOperationTime(ctx, client, r.cfg.MongoDatabase); ok {
			if saveErr := r.state.SaveInitialStartTime(opTime); saveErr != nil {
				r.reporter.Warn(fmt.Sprintf("Impossibile salvare operationTime iniziale: %v", saveErr))
			} else {
				cp.StartOperationTimeT = opTime.T
				cp.StartOperationTimeI = opTime.I
			}
		}
	}

	collection := client.Database(r.cfg.MongoDatabase).Collection(r.cfg.MongoCollection)
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$match", Value: bson.D{{Key: "operationType", Value: "insert"}}}},
	}

	csOpts := options.ChangeStream().SetMaxAwaitTime(5 * time.Second)
	if resumeToken := cp.ConfirmedResumeToken(); len(resumeToken) > 0 {
		csOpts.SetResumeAfter(resumeToken)
		r.reporter.Info(fmt.Sprintf("Ripresa change stream dopo resumeToken confermato (ultimo id=%s)", cp.LastConfirmedID))
	} else if startOp := cp.StartOperationTime(); startOp != nil {
		csOpts.SetStartAtOperationTime(startOp)
		r.reporter.Info(fmt.Sprintf("Avvio change stream da operationTime (%d:%d)", startOp.T, startOp.I))
	} else {
		r.reporter.Info("Avvio change stream in ascolto dei nuovi insert")
	}

	stream, err := collection.Watch(ctx, pipeline, csOpts)
	if err != nil {
		return fmt.Errorf("apertura change stream su %s.%s: %w", r.cfg.MongoDatabase, r.cfg.MongoCollection, err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = stream.Close(closeCtx)
	}()

	for stream.Next(ctx) {
		rawEvent := slices.Clone(stream.Current)
		resumeToken := slices.Clone(stream.ResumeToken())

		if err := r.handleChangeEvent(ctx, pub, rawEvent, resumeToken); err != nil {
			return err
		}
	}

	if err := stream.Err(); err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return context.Canceled
		}
		return fmt.Errorf("lettura change stream: %w", err)
	}
	return ctx.Err()
}

func (r *ServiceRunner) handleChangeEvent(ctx context.Context, pub **Publisher, rawEvent, resumeToken bson.Raw) error {
	fullDoc, err := extractInsertFullDocument(rawEvent)
	if err != nil {
		r.reporter.Warn(fmt.Sprintf("Evento change stream ignorato: %v", err))
		return nil
	}

	notification, body, err := transformProgramRequest(fullDoc)
	if err != nil {
		r.reporter.Error(fmt.Sprintf("Documento program_requests scartato per formato non valido: %v", err))
		if len(resumeToken) > 0 {
			if saveErr := r.state.SaveConfirmed(resumeToken, "INVALID_SKIPPED"); saveErr != nil {
				return fmt.Errorf("salvataggio resumeToken dopo scarto documento non valido: %w", saveErr)
			}
		}
		return nil
	}

	res, err := r.publishUntilConfirmed(ctx, pub, notification.ID, body)
	if err != nil {
		// Non avanza il resumeToken: al prossimo avvio verra riletto e ripubblicato con lo stesso x-transaction-id.
		return err
	}

	if err := r.state.SaveConfirmed(resumeToken, notification.ID); err != nil {
		r.reporter.Error(fmt.Sprintf(
			"Messaggio id=%s confermato dal broker (messageId=%s, x-transaction-id=%s) ma errore salvataggio resumeToken: %v",
			notification.ID, res.MessageID, res.TransactionID, err,
		))
		return err
	}

	r.reporter.Info(fmt.Sprintf(
		"Inviato e confermato id=%s corporateSerial=%s episodeNumber=%v messageId=%s x-transaction-id=%s",
		notification.ID, notification.CorporateSerial, notification.EpisodeNumber, res.MessageID, res.TransactionID,
	))
	return nil
}

func (r *ServiceRunner) publishUntilConfirmed(ctx context.Context, pub **Publisher, id string, body []byte) (PublishResult, error) {
	txID := transactionIDForRequest(id)
	attempt := 0
	for {
		if err := ctx.Err(); err != nil {
			return PublishResult{}, err
		}

		if err := r.ensurePublisher(ctx, pub); err != nil {
			attempt++
			delay := backoffDuration(r.cfg.ReconnectDelay, attempt, maxReconnectBackoff)
			r.reporter.Error(fmt.Sprintf(
				"Connessione RabbitMQ non disponibile per id=%s (x-transaction-id=%s, tentativo=%d): %v. Nuovo tentativo tra %s",
				id, txID, attempt, err, delay,
			))
			if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
				return PublishResult{}, sleepErr
			}
			continue
		}

		res, err := (*pub).Publish(ctx, id, body)
		if err == nil {
			return res, nil
		}

		// Qualsiasi errore di invio/conferma/mandatory chiude il canale e forza una nuova pubblicazione pulita
		// con nuovo messageId e medesimo x-transaction-id.
		(*pub).Close()
		*pub = nil

		if ctx.Err() != nil {
			return PublishResult{}, ctx.Err()
		}

		attempt++
		delay := backoffDuration(r.cfg.ReconnectDelay, attempt, maxReconnectBackoff)
		r.reporter.Error(fmt.Sprintf(
			"Mancata conferma broker per id=%s (messageId=%s, x-transaction-id=%s, tentativo=%d): %v. Ripubblicazione tra %s",
			id, res.MessageID, txID, attempt, err, delay,
		))
		if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
			return PublishResult{}, sleepErr
		}
	}
}

func (r *ServiceRunner) ensurePublisher(ctx context.Context, pub **Publisher) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if *pub != nil && !(*pub).IsClosed() {
		return nil
	}
	if *pub != nil {
		(*pub).Close()
		*pub = nil
	}
	connected, err := r.dialPubFunc(r.cfg)
	if err != nil {
		return err
	}
	*pub = connected
	return nil
}

func fetchClusterOperationTime(ctx context.Context, client *mongo.Client, dbName string) (bson.Timestamp, bool) {
	cmdCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var raw bson.Raw
	if err := client.Database(dbName).RunCommand(cmdCtx, bson.D{{Key: "hello", Value: 1}}).Decode(&raw); err != nil {
		return bson.Timestamp{}, false
	}
	val, err := raw.LookupErr("operationTime")
	if err != nil {
		return bson.Timestamp{}, false
	}
	t, i, ok := val.TimestampOK()
	if !ok || (t == 0 && i == 0) {
		return bson.Timestamp{}, false
	}
	return bson.Timestamp{T: t, I: i}, true
}

func backoffDuration(base time.Duration, attempt int, maxDelay time.Duration) time.Duration {
	if base <= 0 {
		base = 5 * time.Second
	}
	if attempt <= 1 {
		if base > maxDelay {
			return maxDelay
		}
		return base
	}
	d := base
	for i := 1; i < attempt; i++ {
		if d >= maxDelay/2 {
			return maxDelay
		}
		d *= 2
	}
	if d > maxDelay {
		return maxDelay
	}
	return d
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}
