package main

import (
	"context"
	"errors"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func mapLookup(values map[string]string) envLookupFunc {
	return func(key string) (string, bool) {
		v, ok := values[key]
		return v, ok
	}
}

func baseValidEnv() map[string]string {
	return map[string]string{
		"MONGO_URI":         "mongodb://user:pass@mongo1.local:27017,mongo2.local:27017/?replicaSet=rs0",
		"RABBITMQ_HOST":     "rabbitmq-sfera.local",
		"RABBITMQ_USER":     "sfera_writer",
		"RABBITMQ_PASSWORD": "p@ss:w/rd#1",
	}
}

func TestTransformRealProgramRequestDocument(t *testing.T) {
	const extJSON = `{
	  "_id": "702edf6d-bb32-40a0-9d8a-23af685b633a",
	  "date": { "$date": "2026-11-30T16:41:23.816Z" },
	  "creation_date": { "$date": { "$numberLong": "-62135596800000" } },
	  "message_id": "urn:uuid:f77c51de-601d-428b-bccc-8b86989e9e9d",
	  "message_type": "Request",
	  "origin": "ASPID",
	  "destination": "T3",
	  "done": true,
	  "has_error": false,
	  "programs": [
	    {
	      "action": "Add",
	      "corporate_serial": "704699",
	      "duration": "00:48:10:05",
	      "program_id": { "$numberLong": "2905970" },
	      "episode_id": { "$numberLong": "2899672" },
	      "episode_number": 31,
	      "organization_unit": "1751",
	      "title": "LA NOTTATANZA 2026",
	      "title_episode": "LANCIO PT31 NOTTATANZA 20261130"
	    },
	    {
	      "action": "Add",
	      "corporate_serial": "IGNORED_SECOND",
	      "duration": "00:01:00:00",
	      "episode_number": 99,
	      "title": "IGNORATO",
	      "title_episode": "IGNORATO"
	    }
	  ]
	}`

	var rawDoc bson.Raw
	if err := bson.UnmarshalExtJSON([]byte(extJSON), false, &rawDoc); err != nil {
		t.Fatalf("UnmarshalExtJSON fallito: %v", err)
	}

	got, body, err := transformProgramRequest(rawDoc)
	if err != nil {
		t.Fatalf("transformProgramRequest ha restituito errore: %v", err)
	}

	const wantJSON = `{"id":"702edf6d-bb32-40a0-9d8a-23af685b633a","dateTime":"2026-11-30T16:41:23.816Z","corporateSerial":"704699","duration":"00:48:10:05","episodeNumber":31,"notes":"","title":"LA NOTTATANZA 2026","titleEpisode":"LANCIO PT31 NOTTATANZA 20261130"}`
	if string(body) != wantJSON {
		t.Fatalf("JSON prodotto diverso dall'atteso:\nottenuto: %s\natteso:   %s", string(body), wantJSON)
	}
	if got.Notes != "" {
		t.Fatalf("notes deve essere stringa vuota, trovato %q", got.Notes)
	}
}

func TestTransformObjectIDAndUnescapedUTF8(t *testing.T) {
	oid, err := bson.ObjectIDFromHex("6b0bf0dd6f68a5d6a780a1dc")
	if err != nil {
		t.Fatal(err)
	}
	docBytes, err := bson.Marshal(bson.D{
		{Key: "_id", Value: oid},
		{Key: "date", Value: bson.NewDateTimeFromTime(time.Date(2026, 12, 1, 8, 30, 0, 0, time.UTC))},
		{Key: "programs", Value: bson.A{
			bson.D{
				{Key: "corporate_serial", Value: "123456"},
				{Key: "duration", Value: "01:00:00:00"},
				{Key: "episode_number", Value: int32(1)},
				{Key: "title", Value: "ARTE & MUSICA"},
				{Key: "title_episode", Value: "EPISODIO <1>"},
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	_, body, err := transformProgramRequest(bson.Raw(docBytes))
	if err != nil {
		t.Fatalf("errore inatteso: %v", err)
	}
	if strings.Contains(string(body), `\u0026`) || strings.Contains(string(body), `\u003c`) {
		t.Fatalf("caratteri HTML non devono essere escaped in JSON UTF-8: %s", body)
	}
	if !strings.Contains(string(body), `"id":"6b0bf0dd6f68a5d6a780a1dc"`) {
		t.Fatalf("id ObjectID non convertito correttamente: %s", body)
	}
}

func TestTransformRejectsInvalidDocuments(t *testing.T) {
	cases := []struct {
		name string
		doc  bson.D
	}{
		{
			name: "senza _id",
			doc:  bson.D{{Key: "date", Value: "2026-12-01T00:00:00Z"}},
		},
		{
			name: "senza date",
			doc:  bson.D{{Key: "_id", Value: "id-1"}, {Key: "programs", Value: bson.A{bson.D{}}}},
		},
		{
			name: "programs vuoto",
			doc: bson.D{
				{Key: "_id", Value: "id-1"},
				{Key: "date", Value: "2026-12-01T00:00:00Z"},
				{Key: "programs", Value: bson.A{}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := bson.Marshal(tc.doc)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := transformProgramRequest(bson.Raw(raw)); err == nil {
				t.Fatalf("atteso errore per caso %q", tc.name)
			}
		})
	}
}

type fakeConfirm struct {
	acked bool
	err   error
}

func (f fakeConfirm) WaitContext(_ context.Context) (bool, error) {
	return f.acked, f.err
}

type capturedPublish struct {
	exchange  string
	key       string
	mandatory bool
	immediate bool
	msg       amqp.Publishing
}

type fakeAMQPChannel struct {
	published []capturedPublish
	onPublish func(attempt int, ch *fakeAMQPChannel) (confirmWaiter, error)
	closed    bool
}

func (f *fakeAMQPChannel) PublishWithDeferredConfirmWithContext(
	_ context.Context,
	exchange, key string,
	mandatory, immediate bool,
	msg amqp.Publishing,
) (confirmWaiter, error) {
	f.published = append(f.published, capturedPublish{
		exchange:  exchange,
		key:       key,
		mandatory: mandatory,
		immediate: immediate,
		msg:       msg,
	})
	return f.onPublish(len(f.published), f)
}

func (f *fakeAMQPChannel) Close() error {
	f.closed = true
	return nil
}

func TestPublisherConfirmMandatoryAndHeaders(t *testing.T) {
	reqID := "702edf6d-bb32-40a0-9d8a-23af685b633a"
	body := []byte(`{"id":"702edf6d-bb32-40a0-9d8a-23af685b633a"}`)

	// Caso 1: messaggio mandatory non instradato (basic.return + basic.ack) -> DEVE fallire!
	returnsCh := make(chan amqp.Return, 2)
	fakeChUnroutable := &fakeAMQPChannel{
		onPublish: func(_ int, _ *fakeAMQPChannel) (confirmWaiter, error) {
			returnsCh <- amqp.Return{
				ReplyCode:  312,
				ReplyText:  "NO_ROUTE",
				Exchange:   defaultRabbitExchange,
				RoutingKey: defaultRabbitRoutingKey,
			}
			return fakeConfirm{acked: true, err: nil}, nil
		},
	}
	pubUnroutable := &Publisher{
		channel:        fakeChUnroutable,
		returns:        returnsCh,
		channelCloses:  make(chan *amqp.Error, 1),
		connCloses:     make(chan *amqp.Error, 1),
		exchange:       defaultRabbitExchange,
		routingKey:     defaultRabbitRoutingKey,
		publishTimeout: 5 * time.Second,
		now:            func() time.Time { return time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC) },
		newMessageID:   uuid.NewString,
	}
	if _, err := pubUnroutable.Publish(context.Background(), reqID, body); err == nil || !strings.Contains(err.Error(), "NO_ROUTE") {
		t.Fatalf("atteso errore per basic.return mandatory, ottenuto: %v", err)
	}

	// Caso 2: NACK dal broker -> DEVE fallire!
	fakeChNack := &fakeAMQPChannel{
		onPublish: func(_ int, _ *fakeAMQPChannel) (confirmWaiter, error) {
			return fakeConfirm{acked: false, err: nil}, nil
		},
	}
	pubNack := &Publisher{
		channel:        fakeChNack,
		returns:        make(chan amqp.Return, 1),
		channelCloses:  make(chan *amqp.Error, 1),
		connCloses:     make(chan *amqp.Error, 1),
		exchange:       defaultRabbitExchange,
		routingKey:     defaultRabbitRoutingKey,
		publishTimeout: 5 * time.Second,
		now:            time.Now,
		newMessageID:   uuid.NewString,
	}
	if _, err := pubNack.Publish(context.Background(), reqID, body); err == nil || !strings.Contains(err.Error(), "nack") {
		t.Fatalf("atteso errore per nack del broker, ottenuto: %v", err)
	}

	// Caso 3: due pubblicazioni della stessa richiesta -> messageId nuovo ogni volta, x-transaction-id identico e UUID valido!
	fakeChOK := &fakeAMQPChannel{
		onPublish: func(_ int, _ *fakeAMQPChannel) (confirmWaiter, error) {
			return fakeConfirm{acked: true, err: nil}, nil
		},
	}
	pubOK := &Publisher{
		channel:        fakeChOK,
		returns:        make(chan amqp.Return, 1),
		channelCloses:  make(chan *amqp.Error, 1),
		connCloses:     make(chan *amqp.Error, 1),
		exchange:       defaultRabbitExchange,
		routingKey:     defaultRabbitRoutingKey,
		publishTimeout: 5 * time.Second,
		now:            time.Now,
		newMessageID:   uuid.NewString,
	}

	res1, err := pubOK.Publish(context.Background(), reqID, body)
	if err != nil {
		t.Fatalf("prima pubblicazione fallita: %v", err)
	}
	res2, err := pubOK.Publish(context.Background(), reqID, body)
	if err != nil {
		t.Fatalf("seconda pubblicazione fallita: %v", err)
	}

	if res1.MessageID == res2.MessageID {
		t.Fatalf("messageId deve essere nuovo a ogni pubblicazione, trovato uguale: %s", res1.MessageID)
	}
	if _, err := uuid.Parse(res1.MessageID); err != nil {
		t.Fatalf("messageId non e un UUID valido: %v", err)
	}
	if res1.TransactionID != res2.TransactionID {
		t.Fatalf("x-transaction-id deve rimanere identico in caso di ripubblicazione: %s != %s", res1.TransactionID, res2.TransactionID)
	}
	if _, err := uuid.Parse(res1.TransactionID); err != nil {
		t.Fatalf("x-transaction-id deve essere un UUID valido: %v", err)
	}

	gotMsg := fakeChOK.published[0]
	if gotMsg.exchange != "sfera.editorial-integration.events" {
		t.Fatalf("exchange errato: %q", gotMsg.exchange)
	}
	if gotMsg.key != "sfera.editorial-integration.virtual-migration.request" {
		t.Fatalf("routingKey errata: %q", gotMsg.key)
	}
	if !gotMsg.mandatory {
		t.Fatal("mandatory deve essere true")
	}
	if gotMsg.msg.DeliveryMode != amqp.Persistent {
		t.Fatalf("DeliveryMode deve essere Persistent (2), trovato %d", gotMsg.msg.DeliveryMode)
	}
	if gotMsg.msg.ContentType != "application/json" {
		t.Fatalf("ContentType errato: %q", gotMsg.msg.ContentType)
	}
	if gotMsg.msg.AppId != "NotifyProgramRequest" {
		t.Fatalf("AppId errato: %q", gotMsg.msg.AppId)
	}
	if gotMsg.msg.Headers["x-correlation-id"] != reqID {
		t.Fatalf("x-correlation-id errato: %v", gotMsg.msg.Headers["x-correlation-id"])
	}
	if gotMsg.msg.Headers["x-transaction-id"] != res1.TransactionID {
		t.Fatalf("x-transaction-id errato: %v", gotMsg.msg.Headers["x-transaction-id"])
	}
}

func TestHandleChangeEventPersistsCheckpointOnlyAfterBrokerConfirm(t *testing.T) {
	tmpDir := t.TempDir()
	tokenPath := filepath.Join(tmpDir, "resume_token.json")

	var attempts int
	var messageIDs []string
	var txIDs []string

	runner := &ServiceRunner{
		cfg: Config{
			RabbitExchange:   defaultRabbitExchange,
			RabbitRoutingKey: defaultRabbitRoutingKey,
			ResumeTokenFile:  tokenPath,
			PublishTimeout:   5 * time.Second,
			ReconnectDelay:   10 * time.Millisecond,
		},
		state:    newStateStore(tokenPath),
		reporter: logReporter{},
	}

	runner.dialPubFunc = func(cfg Config) (*Publisher, error) {
		ch := &fakeAMQPChannel{
			onPublish: func(_ int, f *fakeAMQPChannel) (confirmWaiter, error) {
				attempts++
				last := f.published[len(f.published)-1].msg
				messageIDs = append(messageIDs, last.MessageId)
				txIDs = append(txIDs, last.Headers["x-transaction-id"].(string))

				if attempts == 1 {
					// Primo tentativo: broker rifiuta (nack). Il token NON deve essere salvato!
					if _, exists, _ := runner.state.Load(); exists {
						t.Error("resumeToken salvato prima della conferma del broker!")
					}
					return fakeConfirm{acked: false, err: nil}, nil
				}
				return fakeConfirm{acked: true, err: nil}, nil
			},
		}
		return &Publisher{
			channel:        ch,
			returns:        make(chan amqp.Return, 1),
			channelCloses:  make(chan *amqp.Error, 1),
			connCloses:     make(chan *amqp.Error, 1),
			exchange:       cfg.RabbitExchange,
			routingKey:     cfg.RabbitRoutingKey,
			publishTimeout: cfg.PublishTimeout,
			now:            time.Now,
			newMessageID:   uuid.NewString,
		}, nil
	}

	eventBytes, err := bson.Marshal(bson.D{
		{Key: "operationType", Value: "insert"},
		{Key: "fullDocument", Value: bson.D{
			{Key: "_id", Value: "req-42"},
			{Key: "date", Value: bson.NewDateTimeFromTime(time.Date(2026, 11, 30, 16, 41, 23, 816000000, time.UTC))},
			{Key: "programs", Value: bson.A{
				bson.D{
					{Key: "corporate_serial", Value: "704699"},
					{Key: "duration", Value: "00:48:10:05"},
					{Key: "episode_number", Value: int32(31)},
					{Key: "title", Value: "TITOLO"},
					{Key: "title_episode", Value: "EPISODIO"},
				},
			}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	tokenBytes, err := bson.Marshal(bson.D{{Key: "_data", Value: "82674B"}})
	if err != nil {
		t.Fatal(err)
	}

	var pub *Publisher
	if err := runner.handleChangeEvent(context.Background(), &pub, bson.Raw(eventBytes), bson.Raw(tokenBytes)); err != nil {
		t.Fatalf("handleChangeEvent fallito: %v", err)
	}
	if pub != nil {
		pub.Close()
	}

	if attempts != 2 {
		t.Fatalf("attesi 2 tentativi (1 nack + 1 ack), effettuati %d", attempts)
	}
	if messageIDs[0] == messageIDs[1] {
		t.Fatalf("messageId non rigenerato al retry: %s", messageIDs[0])
	}
	if txIDs[0] != txIDs[1] {
		t.Fatalf("x-transaction-id cambiato al retry: %s vs %s", txIDs[0], txIDs[1])
	}

	cp, exists, err := runner.state.Load()
	if err != nil || !exists {
		t.Fatalf("resumeToken non salvato dopo conferma broker: exists=%v err=%v", exists, err)
	}
	if cp.LastConfirmedID != "req-42" || string(cp.ConfirmedResumeToken()) != string(tokenBytes) {
		t.Fatalf("checkpoint inatteso: %+v", cp)
	}
}

func TestHandleChangeEventDoesNotSaveTokenWhenCancelledBeforeConfirm(t *testing.T) {
	tmpDir := t.TempDir()
	tokenPath := filepath.Join(tmpDir, "resume_token.json")

	ctx, cancel := context.WithCancel(context.Background())
	runner := &ServiceRunner{
		cfg: Config{
			RabbitExchange:   defaultRabbitExchange,
			RabbitRoutingKey: defaultRabbitRoutingKey,
			ResumeTokenFile:  tokenPath,
			PublishTimeout:   5 * time.Second,
			ReconnectDelay:   50 * time.Millisecond,
		},
		state:    newStateStore(tokenPath),
		reporter: logReporter{},
		dialPubFunc: func(_ Config) (*Publisher, error) {
			cancel()
			return nil, errors.New("broker irraggiungibile")
		},
	}

	eventBytes, _ := bson.Marshal(bson.D{
		{Key: "operationType", Value: "insert"},
		{Key: "fullDocument", Value: bson.D{
			{Key: "_id", Value: "req-unconfirmed"},
			{Key: "date", Value: "2026-11-30T16:41:23.816Z"},
			{Key: "programs", Value: bson.A{bson.D{{Key: "corporate_serial", Value: "1"}}}},
		}},
	})
	tokenBytes, _ := bson.Marshal(bson.D{{Key: "_data", Value: "TOKEN"}})

	var pub *Publisher
	err := runner.handleChangeEvent(ctx, &pub, bson.Raw(eventBytes), bson.Raw(tokenBytes))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("atteso context.Canceled, ottenuto: %v", err)
	}
	if _, exists, _ := runner.state.Load(); exists {
		t.Fatal("il resumeToken NON deve essere salvato se il broker non ha confermato il messaggio")
	}
}

func TestParseConfigDefaultsAndValidation(t *testing.T) {
	baseDir := `E:\Scripts\notify-program-to-sfera`
	cfg, err := parseConfig(mapLookup(baseValidEnv()), baseDir)
	if err != nil {
		t.Fatalf("parseConfig fallito: %v", err)
	}
	if cfg.MongoDatabase != "T3_IS" || cfg.MongoCollection != "program_requests" {
		t.Fatalf("default MongoDB inattesi: db=%s coll=%s", cfg.MongoDatabase, cfg.MongoCollection)
	}
	if !cfg.RabbitTLS || cfg.RabbitPort != 5671 || cfg.RabbitVhost != "vsfera" {
		t.Fatalf("default RabbitMQ AMQPS inattesi: tls=%v port=%d vhost=%s", cfg.RabbitTLS, cfg.RabbitPort, cfg.RabbitVhost)
	}
	if cfg.RabbitExchange != "sfera.editorial-integration.events" ||
		cfg.RabbitRoutingKey != "sfera.editorial-integration.virtual-migration.request" {
		t.Fatalf("default exchange/routingKey inattesi: %s / %s", cfg.RabbitExchange, cfg.RabbitRoutingKey)
	}

	u, err := url.Parse(cfg.RabbitURL)
	if err != nil {
		t.Fatalf("RabbitURL non valido: %v", err)
	}
	pass, _ := u.User.Password()
	if u.Scheme != "amqps" || pass != "p@ss:w/rd#1" || u.Path != "/vsfera" {
		t.Fatalf("RabbitURL costruito in modo errato: %s", u.Redacted())
	}

	// Rifiuto esplicito del default exchange vuoto.
	envEmptyEx := baseValidEnv()
	envEmptyEx["RABBITMQ_EXCHANGE"] = "   "
	if _, err := parseConfig(mapLookup(envEmptyEx), baseDir); err == nil {
		t.Fatal("atteso errore per RABBITMQ_EXCHANGE vuoto (default exchange non consentito)")
	}

	// Percorsi relativi risolti rispetto alla cartella del .env.
	envRelCert := baseValidEnv()
	envRelCert["RABBITMQ_CA_CERT"] = "certs/prod.pem"
	cfgCert, err := parseConfig(mapLookup(envRelCert), baseDir)
	if err != nil {
		t.Fatalf("parseConfig con RABBITMQ_CA_CERT fallito: %v", err)
	}
	wantCert := filepath.Join(baseDir, "certs", "prod.pem")
	if cfgCert.RabbitCACert != wantCert {
		t.Fatalf("percorso relativo RABBITMQ_CA_CERT = %q, atteso %q", cfgCert.RabbitCACert, wantCert)
	}
}
