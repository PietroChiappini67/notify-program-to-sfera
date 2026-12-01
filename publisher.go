package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

type PublishResult struct {
	MessageID     string
	TransactionID string
	CorrelationID string
}

type confirmWaiter interface {
	WaitContext(ctx context.Context) (bool, error)
}

type amqpChannelAPI interface {
	PublishWithDeferredConfirmWithContext(
		ctx context.Context,
		exchange, key string,
		mandatory, immediate bool,
		msg amqp.Publishing,
	) (confirmWaiter, error)
	Close() error
}

type realAMQPChannel struct {
	ch *amqp.Channel
}

func (r realAMQPChannel) PublishWithDeferredConfirmWithContext(
	ctx context.Context,
	exchange, key string,
	mandatory, immediate bool,
	msg amqp.Publishing,
) (confirmWaiter, error) {
	return r.ch.PublishWithDeferredConfirmWithContext(ctx, exchange, key, mandatory, immediate, msg)
}

func (r realAMQPChannel) Close() error {
	return r.ch.Close()
}

type Publisher struct {
	mu             sync.Mutex
	conn           *amqp.Connection
	channel        amqpChannelAPI
	returns        <-chan amqp.Return
	channelCloses  <-chan *amqp.Error
	connCloses     <-chan *amqp.Error
	exchange       string
	routingKey     string
	publishTimeout time.Duration
	now            func() time.Time
	newMessageID   func() string
}

func dialPublisher(cfg Config) (*Publisher, error) {
	if cfg.RabbitExchange == "" {
		return nil, errors.New("RABBITMQ_EXCHANGE vuoto: pubblicazione sul default exchange vietata")
	}

	amqpCfg := amqp.Config{
		Vhost:     cfg.RabbitVhost,
		Heartbeat: 10 * time.Second,
		Locale:    "en_US",
	}
	if cfg.RabbitTLS {
		tlsCfg, err := buildTLSConfig(cfg.RabbitHost, cfg.RabbitCACert)
		if err != nil {
			return nil, err
		}
		amqpCfg.TLSClientConfig = tlsCfg
	}

	conn, err := amqp.DialConfig(cfg.RabbitURL, amqpCfg)
	if err != nil {
		return nil, fmt.Errorf("connessione RabbitMQ (%s:%d vhost=%s tls=%v): %w",
			cfg.RabbitHost, cfg.RabbitPort, cfg.RabbitVhost, cfg.RabbitTLS, err)
	}

	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("apertura canale RabbitMQ: %w", err)
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("attivazione publisher confirms su RabbitMQ: %w", err)
	}

	returns := ch.NotifyReturn(make(chan amqp.Return, 16))
	chCloses := ch.NotifyClose(make(chan *amqp.Error, 1))
	connCloses := conn.NotifyClose(make(chan *amqp.Error, 1))

	log.Printf("Connesso a RabbitMQ %s:%d vhost=%s exchange=%s routingKey=%s (amqps=%v)",
		cfg.RabbitHost, cfg.RabbitPort, cfg.RabbitVhost, cfg.RabbitExchange, cfg.RabbitRoutingKey, cfg.RabbitTLS)

	return &Publisher{
		conn:           conn,
		channel:        realAMQPChannel{ch: ch},
		returns:        returns,
		channelCloses:  chCloses,
		connCloses:     connCloses,
		exchange:       cfg.RabbitExchange,
		routingKey:     cfg.RabbitRoutingKey,
		publishTimeout: cfg.PublishTimeout,
		now:            func() time.Time { return time.Now().UTC() },
		newMessageID:   uuid.NewString,
	}, nil
}

func (p *Publisher) IsClosed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.channel == nil {
		return true
	}
	if p.conn != nil && p.conn.IsClosed() {
		return true
	}
	select {
	case err, ok := <-p.channelCloses:
		if !ok || err != nil {
			return true
		}
	default:
	}
	select {
	case err, ok := <-p.connCloses:
		if !ok || err != nil {
			return true
		}
	default:
	}
	return false
}

// Publish invia il messaggio JSON sull'exchange configurato con flag mandatory=true,
// deliveryMode persistente e publisher confirm. Ritorna nil solo dopo ack del broker
// e in assenza di basic.return o chiusura canale.
func (p *Publisher) Publish(ctx context.Context, id string, body []byte) (PublishResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.exchange == "" {
		return PublishResult{}, errors.New("exchange vuoto non consentito")
	}
	if p.channel == nil {
		return PublishResult{}, errors.New("canale RabbitMQ non disponibile")
	}

	// Svuota eventuali return residui precedenti prima del nuovo invio sincrono.
	for {
		select {
		case <-p.returns:
		default:
			goto drained
		}
	}
drained:

	msgID := p.newMessageID()
	txID := transactionIDForRequest(id)
	result := PublishResult{
		MessageID:     msgID,
		TransactionID: txID,
		CorrelationID: id,
	}

	publishing := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		AppId:        appIDNotifyProgram,
		MessageId:    msgID,
		Timestamp:    p.now(),
		Headers: amqp.Table{
			"x-correlation-id": id,
			"x-transaction-id": txID,
		},
		Body: body,
	}

	pubCtx, cancel := context.WithTimeout(ctx, p.publishTimeout)
	defer cancel()

	confirmation, err := p.channel.PublishWithDeferredConfirmWithContext(
		pubCtx,
		p.exchange,
		p.routingKey,
		true,  // mandatory: fallisce se nessuna coda riceve il messaggio
		false, // immediate
		publishing,
	)
	if err != nil {
		return result, fmt.Errorf("pubblicazione su RabbitMQ fallita: %w", err)
	}
	if confirmation == nil {
		return result, errors.New("publisher confirm non disponibile sul canale RabbitMQ")
	}

	acked, waitErr := confirmation.WaitContext(pubCtx)

	// In AMQP 0-9-1 un messaggio mandatory non instradabile genera basic.return prima di basic.ack:
	// va verificato prioritariamente per non considerare inviato un messaggio scartato.
	select {
	case ret, ok := <-p.returns:
		if ok {
			return result, fmt.Errorf("messaggio mandatory non instradato a nessuna coda (%d %s, exchange=%s, routingKey=%s)",
				ret.ReplyCode, ret.ReplyText, ret.Exchange, ret.RoutingKey)
		}
	default:
	}

	if waitErr != nil {
		if closeErr := p.drainCloseError(); closeErr != nil {
			return result, fmt.Errorf("canale/connessione RabbitMQ chiusi durante attesa conferma (%v): %w", closeErr, waitErr)
		}
		return result, fmt.Errorf("attesa conferma broker fallita: %w", waitErr)
	}

	if !acked {
		if closeErr := p.drainCloseError(); closeErr != nil {
			return result, fmt.Errorf("conferma negativa per chiusura canale/connessione RabbitMQ: %w", closeErr)
		}
		return result, errors.New("messaggio rifiutato dal broker RabbitMQ (nack)")
	}

	return result, nil
}

func (p *Publisher) drainCloseError() error {
	select {
	case chErr := <-p.channelCloses:
		if chErr != nil {
			return chErr
		}
	default:
	}
	select {
	case connErr := <-p.connCloses:
		if connErr != nil {
			return connErr
		}
	default:
	}
	return nil
}

func (p *Publisher) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.channel != nil {
		_ = p.channel.Close()
		p.channel = nil
	}
	if p.conn != nil {
		_ = p.conn.Close()
		p.conn = nil
	}
}
